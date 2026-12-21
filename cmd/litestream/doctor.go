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
	"reflect"
	"sort"
	"strings"
	"text/tabwriter"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
	yamlv2 "gopkg.in/yaml.v2"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/s3"
)

// DoctorCommand inspects a Litestream configuration for S3 region
// configuration risks (unpinned buckets, ambient AWS SDK region reliance,
// YAML-vs-URL region conflicts, and optional live S3 bucket region mismatches)
// and can optionally pin discovered regions in place with -fix.
type DoctorCommand struct {
	stdin           io.Reader
	stdout          io.Writer
	stderr          io.Writer
	copiedLegacyEnv copiedLitestreamEnv
}

// DoctorReport is the structured output of `litestream doctor -json`.
type DoctorReport struct {
	ConfigPath string          `json:"config_path"`
	Findings   []DoctorFinding `json:"findings"`
	Fixed      bool            `json:"fixed,omitempty"`
}

// DoctorFinding describes the S3 region diagnosis for one configured replica.
type DoctorFinding struct {
	DBPath          string `json:"db_path,omitempty"`
	ReplicaType     string `json:"replica_type,omitempty"`
	Bucket          string `json:"bucket,omitempty"`
	Status          string `json:"status"` // "ok", "warn", "error"
	EffectiveRegion string `json:"effective_region,omitempty"`
	RegionSource    string `json:"region_source,omitempty"`
	BucketRegion    string `json:"bucket_region,omitempty"`
	ListAccess      string `json:"list_access,omitempty"` // "ok", "error", "skipped" (populated under -check-s3)
	Message         string `json:"message,omitempty"`
	Suggestion      string `json:"suggestion,omitempty"`
	Fixed           bool   `json:"fixed,omitempty"`
}

type replicaFix struct {
	findingIndex int
	dbIndex      int
	legacyIndex  int // -1 for singular `replica`, >=0 for `replicas[i]`
	targetRegion string
	client       *s3.ReplicaClient
	verifiedList bool
}

type replicaSnapshot struct {
	dbIndex     int
	legacyIndex int
	dbPath      string
	dbDir       string
	bucket      string
	path        string
	region      string
	endpoint    string
}

type byteSpanEdit struct {
	start       int
	end         int
	replacement string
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
	checkS3 := fs.Bool("check-s3", false, "query S3 GetBucketLocation and ListObjectsV2 to verify bucket regions and access")
	fix := fs.Bool("fix", false, "apply safe in-place config fixes (pin discovered S3 regions, migrate single-element replicas: to replica:, remove deprecated replica.name; implies -check-s3)")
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
	rawDoc, err := unmarshalRawYAMLDocV2(rawBytes, expandEnv)
	if err != nil {
		return err
	}

	report := DoctorReport{
		ConfigPath: resolvedPath,
		Findings:   []DoctorFinding{},
	}
	var (
		fixes             []replicaFix
		replicasFixes     []replicasFix
		nameFixes         []replicaNameFix
		hasUnfixableError bool
	)

	yamlKeyFindings, err := diagnoseYAMLConfigKeys(rawBytes, expandEnv)
	if err != nil {
		return err
	}
	report.Findings = append(report.Findings, yamlKeyFindings...)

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
		if legacyIndex >= 0 {
			findingIdx := len(report.Findings)
			finding, repFix := diagnoseDeprecatedReplicas(dbPath, repType, resolvedPath, isStdin, findingIdx, dbIdx)
			report.Findings = append(report.Findings, finding)
			replicasFixes = append(replicasFixes, repFix)
		}
		if hasDeprecatedReplicaName(rawDoc, dbIdx, legacyIndex) {
			findingIdx := len(report.Findings)
			finding, nameFix := diagnoseDeprecatedReplicaName(dbPath, repType, resolvedPath, isStdin, findingIdx, dbIdx)
			report.Findings = append(report.Findings, finding)
			nameFixes = append(nameFixes, nameFix)
		}
		if repType != s3.ReplicaClientType {
			if repType == file.ReplicaClientType {
				findings := diagnoseFileReplica(dbCfg, dbPath, repCfg)
				for _, f := range findings {
					if f.Status == "error" {
						hasUnfixableError = true
					}
				}
				report.Findings = append(report.Findings, findings...)
				continue
			}
			if err := checkReplicaTypeAvailable(repType); err != nil {
				report.Findings = append(report.Findings, DoctorFinding{
					DBPath:      dbPath,
					ReplicaType: repType,
					Status:      "error",
					Message:     err.Error(),
				})
				hasUnfixableError = true
				continue
			}
			report.Findings = append(report.Findings, DoctorFinding{
				DBPath:      dbPath,
				ReplicaType: repType,
				Status:      "ok",
				Message:     "non-S3 replica",
			})
			continue
		}

		findingIdx := len(report.Findings)
		finding, fixTarget := diagnoseS3Replica(ctx, dbPath, repCfg, rawRep, cfg.Region, resolvedPath, isStdin, *checkS3, findingIdx, dbIdx, legacyIndex)
		report.Findings = append(report.Findings, finding)
		if fixTarget != nil {
			fixes = append(fixes, *fixTarget)
		} else if finding.Status == "error" {
			hasUnfixableError = true
		}
	}

	report.Findings = append(report.Findings, diagnoseLegacyCredentialEnv(rawBytes, expandEnv, c.copiedLegacyEnv)...)

	if *fix && (len(fixes) > 0 || len(replicasFixes) > 0 || len(nameFixes) > 0) {
		if err := ctx.Err(); err != nil {
			return err
		}
		for i := range fixes {
			fx := &fixes[i]
			if fx.verifiedList || fx.client == nil {
				continue
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			targetRes := fx.client.CheckBucketListAccess(ctx, fx.targetRegion)
			if targetRes.OK {
				fx.verifiedList = true
				continue
			}
			f := &report.Findings[fx.findingIndex]
			f.Status = "error"
			f.ListAccess = "error"
			f.Message = appendDoctorNote(f.Message, fmt.Sprintf("target region %s ListObjectsV2 failed: %s", fx.targetRegion, s3.FormatAccessError(targetRes)))
			f.Suggestion = ""
			hasUnfixableError = true
		}
		if hasUnfixableError {
			if err := writeDoctorOutput(stdout, report, *jsonOutput); err != nil {
				return err
			}
			return fmt.Errorf("doctor aborted -fix because one or more replicas have unfixable errors")
		}

		beforeSnapshots, err := snapshotS3Replicas(cfg)
		if err != nil {
			_ = writeDoctorOutput(stdout, report, *jsonOutput)
			return fmt.Errorf("snapshot config before fix: %w", err)
		}

		updated, err := applyYAMLFixes(rawBytes, fixes, replicasFixes, nameFixes)
		if err != nil {
			_ = writeDoctorOutput(stdout, report, *jsonOutput)
			return fmt.Errorf("apply config fixes: %w", err)
		}

		if err := verifyFixedConfig(rawBytes, updated, expandEnv, beforeSnapshots, fixes, replicasFixes, nameFixes); err != nil {
			_ = writeDoctorOutput(stdout, report, *jsonOutput)
			return fmt.Errorf("verify updated config: %w", err)
		}

		if err := writeFileAtomicVerified(ctx, expandedPath, origInfo, rawBytes, updated); err != nil {
			_ = writeDoctorOutput(stdout, report, *jsonOutput)
			return fmt.Errorf("write updated config: %w", err)
		}
		report.Fixed = true

		for _, fx := range fixes {
			f := &report.Findings[fx.findingIndex]
			f.Fixed = true
			f.Status = "ok"
			f.EffectiveRegion = fx.targetRegion
			f.RegionSource = "replica"
			if fx.verifiedList {
				f.ListAccess = "ok"
			}
			f.Message = fmt.Sprintf("pinned region: %s in %s", fx.targetRegion, resolvedPath)
			f.Suggestion = ""
		}
		for _, fx := range replicasFixes {
			f := &report.Findings[fx.findingIndex]
			f.Fixed = true
			f.Status = "ok"
			f.Message = fmt.Sprintf("migrated deprecated 'replicas' list to singular 'replica' in %s", resolvedPath)
			f.Suggestion = ""
		}
		for _, fx := range nameFixes {
			f := &report.Findings[fx.findingIndex]
			f.Fixed = true
			f.Status = "ok"
			f.Message = fmt.Sprintf("removed deprecated replica 'name' field in %s", resolvedPath)
			f.Suggestion = ""
		}
	}

	if err := writeDoctorOutput(stdout, report, *jsonOutput); err != nil {
		return err
	}

	for _, f := range report.Findings {
		if f.Status == "error" {
			return fmt.Errorf("doctor found configuration errors")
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
	urlRegion := extractURLRegion(repCfg.URL, repCfg.Endpoint)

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
		if checkS3 {
			finding.ListAccess = "skipped"
		}
		return finding, nil
	default:
		sdkRegion, sdkSource, sdkErr := client.ResolveSDKRegion(ctx)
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

	// Handle S3 Access Point / MRAP ARNs and S3 Express One Zone directory
	// buckets explicitly: GetBucketLocation does not support them, so never
	// fail unrelated buckets or claim live verification on a skipped target.
	if strings.HasPrefix(client.Bucket, "arn:") {
		return diagnoseS3ARNBucket(finding, client.Bucket, checkS3, findingIndex, dbIndex, legacyIndex)
	}
	if isS3DirectoryBucket(client.Bucket) {
		if checkS3 {
			finding.ListAccess = "skipped"
			finding.Message = appendDoctorNote(finding.Message, "live S3 lookup skipped for S3 Express directory bucket")
		}
		if finding.Status == "warn" {
			finding.Suggestion = "set 'region:' explicitly on the replica"
		}
		return finding, nil
	}

	if !checkS3 {
		return finding, nil
	}
	if client.Endpoint != "" {
		finding.ListAccess = "skipped"
		return finding, nil
	}

	return diagnoseS3Live(ctx, client, finding, findingIndex, dbIndex, legacyIndex)
}

func diagnoseS3Live(
	ctx context.Context,
	client *s3.ReplicaClient,
	finding DoctorFinding,
	findingIndex, dbIndex, legacyIndex int,
) (DoctorFinding, *replicaFix) {
	requiresDiscovery := finding.RegionSource == "bucket-discovery"
	lookupRes, lookupErr := client.LookupBucketRegionDetail(ctx)
	if lookupErr == nil {
		bucketRegion := lookupRes.Region
		finding.BucketRegion = bucketRegion
		listRegion := finding.EffectiveRegion
		if listRegion == "" {
			listRegion = bucketRegion
		}
		listRes := client.CheckBucketListAccess(ctx, listRegion)

		var headFallbackNote string
		if lookupRes.FromHeadFallback {
			if s3.IsAccessDeniedError(lookupRes.LocationErr) {
				headFallbackNote = fmt.Sprintf("GetBucketLocation denied; HeadBucket reported %s", bucketRegion)
			} else {
				headFallbackNote = fmt.Sprintf("GetBucketLocation failed; HeadBucket reported %s", bucketRegion)
			}
		}

		if finding.EffectiveRegion != "" && finding.EffectiveRegion != bucketRegion {
			finding.Status = "error"
			finding.Message = fmt.Sprintf("region mismatch: effective %q (%s) != bucket %q", finding.EffectiveRegion, finding.RegionSource, bucketRegion)
			if headFallbackNote != "" {
				finding.Message = appendDoctorNote(finding.Message, headFallbackNote)
			}
			finding.Suggestion = fmt.Sprintf("set 'region: %s' on the replica", bucketRegion)
			if listRes.OK {
				finding.ListAccess = "ok"
			} else {
				finding.ListAccess = "error"
				finding.Message = appendDoctorNote(finding.Message, "ListObjectsV2 failed: "+s3.FormatAccessError(listRes))
			}
			return finding, &replicaFix{
				findingIndex: findingIndex,
				dbIndex:      dbIndex,
				legacyIndex:  legacyIndex,
				targetRegion: bucketRegion,
				client:       client,
			}
		}

		if !listRes.OK {
			finding.ListAccess = "error"
			finding.Status = "error"
			finding.Message = fmt.Sprintf("S3 ListObjectsV2 failed in %s: %s", listRes.Region, s3.FormatAccessError(listRes))
			if headFallbackNote != "" {
				finding.Message = appendDoctorNote(finding.Message, headFallbackNote)
			}
			finding.Suggestion = ""
			return finding, nil
		}

		finding.ListAccess = "ok"
		if requiresDiscovery && lookupRes.FromHeadFallback {
			finding.Status = "error"
			finding.Message = appendDoctorNote(finding.Message, fmt.Sprintf("runtime region discovery failed (%s); ListObjectsV2 succeeded in %s", headFallbackNote, listRes.Region))
			finding.Suggestion = fmt.Sprintf("set 'region: %s' on the replica", bucketRegion)
			return finding, &replicaFix{
				findingIndex: findingIndex,
				dbIndex:      dbIndex,
				legacyIndex:  legacyIndex,
				targetRegion: bucketRegion,
				client:       client,
				verifiedList: true,
			}
		}

		if headFallbackNote != "" {
			finding.Message = appendDoctorNote(finding.Message, headFallbackNote)
		}
		if finding.Status == "warn" {
			finding.Suggestion = fmt.Sprintf("set 'region: %s' on the replica", bucketRegion)
			return finding, &replicaFix{
				findingIndex: findingIndex,
				dbIndex:      dbIndex,
				legacyIndex:  legacyIndex,
				targetRegion: bucketRegion,
				client:       client,
				verifiedList: true,
			}
		}
		return finding, nil
	}

	if ctx.Err() != nil {
		finding.Status = "error"
		finding.ListAccess = "error"
		finding.Message = fmt.Sprintf("cannot verify bucket region via S3 lookup: %v", lookupErr)
		finding.Suggestion = ""
		return finding, nil
	}

	listRes := client.CheckBucketListAccess(ctx, finding.EffectiveRegion)
	if listRes.BucketRegion != "" && finding.BucketRegion == "" {
		finding.BucketRegion = listRes.BucketRegion
	}

	if s3.IsAccessDeniedError(lookupErr) && listRes.OK {
		finding.ListAccess = "ok"
		if requiresDiscovery {
			finding.Status = "error"
			finding.Message = appendDoctorNote(finding.Message, fmt.Sprintf("runtime region discovery failed (GetBucketLocation denied); ListObjectsV2 succeeded in %s", listRes.Region))
			if finding.BucketRegion != "" {
				finding.Suggestion = fmt.Sprintf("set 'region: %s' on the replica", finding.BucketRegion)
				return finding, &replicaFix{
					findingIndex: findingIndex,
					dbIndex:      dbIndex,
					legacyIndex:  legacyIndex,
					targetRegion: finding.BucketRegion,
					client:       client,
					verifiedList: listRes.Region == finding.BucketRegion,
				}
			}
			finding.Suggestion = "set 'region:' explicitly on the replica"
			return finding, nil
		}
		if finding.BucketRegion != "" && finding.EffectiveRegion != "" && finding.EffectiveRegion != finding.BucketRegion {
			finding.Status = "error"
			finding.Message = fmt.Sprintf("region mismatch: effective %q (%s) != bucket %q", finding.EffectiveRegion, finding.RegionSource, finding.BucketRegion)
			finding.Suggestion = fmt.Sprintf("set 'region: %s' on the replica", finding.BucketRegion)
			return finding, &replicaFix{
				findingIndex: findingIndex,
				dbIndex:      dbIndex,
				legacyIndex:  legacyIndex,
				targetRegion: finding.BucketRegion,
				client:       client,
			}
		}
		finding.Message = appendDoctorNote(finding.Message, fmt.Sprintf("GetBucketLocation denied; ListObjectsV2 succeeded in %s", listRes.Region))
		if finding.Status == "warn" && finding.BucketRegion != "" {
			finding.Suggestion = fmt.Sprintf("set 'region: %s' on the replica", finding.BucketRegion)
			return finding, &replicaFix{
				findingIndex: findingIndex,
				dbIndex:      dbIndex,
				legacyIndex:  legacyIndex,
				targetRegion: finding.BucketRegion,
				client:       client,
				verifiedList: listRes.Region == finding.BucketRegion,
			}
		}
		return finding, nil
	}

	if !listRes.OK && listRes.BucketRegion != "" && finding.EffectiveRegion != "" && finding.EffectiveRegion != listRes.BucketRegion {
		finding.ListAccess = "error"
		finding.Status = "error"
		finding.Message = fmt.Sprintf("region mismatch: effective %q (%s) != bucket %q (%s)", finding.EffectiveRegion, finding.RegionSource, listRes.BucketRegion, s3.FormatAccessError(listRes))
		finding.Suggestion = fmt.Sprintf("set 'region: %s' on the replica", listRes.BucketRegion)
		return finding, &replicaFix{
			findingIndex: findingIndex,
			dbIndex:      dbIndex,
			legacyIndex:  legacyIndex,
			targetRegion: listRes.BucketRegion,
			client:       client,
		}
	}

	if !listRes.OK {
		finding.ListAccess = "error"
		finding.Status = "error"
		finding.Message = fmt.Sprintf("S3 ListObjectsV2 failed in %s: %s (GetBucketLocation: %v)", listRes.Region, s3.FormatAccessError(listRes), lookupErr)
		finding.Suggestion = ""
		return finding, nil
	}

	finding.ListAccess = "ok"
	finding.Status = "error"
	finding.Message = fmt.Sprintf("cannot verify bucket region via S3 lookup: %v (ListObjectsV2 succeeded in %s)", lookupErr, listRes.Region)
	finding.Suggestion = ""
	return finding, nil
}

func diagnoseS3ARNBucket(
	finding DoctorFinding,
	bucketARN string,
	checkS3 bool,
	findingIndex, dbIndex, legacyIndex int,
) (DoctorFinding, *replicaFix) {
	if checkS3 {
		finding.ListAccess = "skipped"
	}
	arnRegion := litestream.RegionFromS3ARN(bucketARN)
	if arnRegion == "" {
		// Regionless ARN (e.g. Multi-Region Access Point): never pin a
		// made-up region or claim live verification.
		if checkS3 {
			finding.Message = appendDoctorNote(finding.Message, "live S3 lookup skipped for regionless S3 ARN (MRAP)")
		}
		if finding.Status == "warn" {
			finding.Suggestion = "set 'region:' explicitly on the replica"
		}
		return finding, nil
	}

	if finding.EffectiveRegion != "" && finding.EffectiveRegion != arnRegion {
		finding.Status = "error"
		finding.Message = fmt.Sprintf("region mismatch: effective %q (%s) != ARN region %q (live S3 lookup skipped for S3 ARN)", finding.EffectiveRegion, finding.RegionSource, arnRegion)
		finding.Suggestion = fmt.Sprintf("set 'region: %s' on the replica", arnRegion)
		return finding, &replicaFix{findingIndex: findingIndex, dbIndex: dbIndex, legacyIndex: legacyIndex, targetRegion: arnRegion}
	}

	if finding.Status == "warn" {
		finding.Message = appendDoctorNote(finding.Message, fmt.Sprintf("ARN specifies %s; live S3 lookup skipped for S3 ARN", arnRegion))
		finding.Suggestion = fmt.Sprintf("set 'region: %s' on the replica", arnRegion)
		return finding, &replicaFix{findingIndex: findingIndex, dbIndex: dbIndex, legacyIndex: legacyIndex, targetRegion: arnRegion}
	}

	if checkS3 {
		finding.Message = appendDoctorNote(finding.Message, "live S3 lookup skipped for regional S3 ARN; region matches ARN")
	}
	return finding, nil
}

func isS3DirectoryBucket(bucket string) bool {
	return strings.HasSuffix(bucket, "--x-s3")
}

func appendDoctorNote(existing, note string) string {
	if existing == "" {
		return note
	}
	return existing + "; " + note
}

func extractURLRegion(rawURL, explicitEndpoint string) string {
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
	_, region, endpoint, _ := s3.ParseHost(host)
	if litestream.IsNeonEndpoint(endpoint) && (explicitEndpoint != "" || query.Get("endpoint") != "") {
		return ""
	}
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

// applyYAMLFixes updates only the targeted region, deprecated replicas:, and
// deprecated replica.name entries in the raw YAML bytes using yaml.v3 AST
// positions so all untouched bytes (comments, formatting, escaped literal
// dollar signs like "\x24VAR", and unrelated $ENV_VAR placeholders) remain
// byte-for-byte identical.
// Multi-document YAML files, YAML aliases/merges, anchored nodes, duplicate
// keys, and templated region values are rejected rather than corrupted.
func applyYAMLFixes(raw []byte, fixes []replicaFix, replicasFixes []replicasFix, nameFixes []replicaNameFix) ([]byte, error) {
	current := raw

	// Stage 1: Migrate deprecated single-element `replicas:` lists to `replica:`.
	// Any error aborts atomically, so all later stages only edit singular `replica:`.
	if len(replicasFixes) > 0 {
		dbsNode, err := decodeSingleYAMLDBsNode(current)
		if err != nil {
			return nil, err
		}
		lineStarts := computeLineStarts(current)
		edits := make([]byteSpanEdit, 0, len(replicasFixes)*3)
		for _, fx := range replicasFixes {
			repEdits, err := planReplicasRewriteEdits(current, lineStarts, dbsNode, fx)
			if err != nil {
				return nil, err
			}
			edits = append(edits, repEdits...)
		}
		current, err = applyByteSpanEdits(current, edits)
		if err != nil {
			return nil, err
		}
	}

	// Stage 2: Remove deprecated replica `name:` keys.
	if len(nameFixes) > 0 {
		dbsNode, err := decodeSingleYAMLDBsNode(current)
		if err != nil {
			return nil, err
		}
		lineStarts := computeLineStarts(current)
		edits := make([]byteSpanEdit, 0, len(nameFixes)*2)
		for _, fx := range nameFixes {
			nameEdits, err := planReplicaNameDeleteEdits(current, lineStarts, dbsNode, fx)
			if err != nil {
				return nil, err
			}
			edits = append(edits, nameEdits...)
		}
		current, err = applyByteSpanEdits(current, edits)
		if err != nil {
			return nil, err
		}
	}

	// Stage 3: Pin S3 replica `region:` values.
	if len(fixes) > 0 {
		dbsNode, err := decodeSingleYAMLDBsNode(current)
		if err != nil {
			return nil, err
		}
		lineStarts := computeLineStarts(current)
		eol := detectLineEnding(current)
		edits := make([]byteSpanEdit, 0, len(fixes))
		for _, fix := range fixes {
			repNode, err := findEditableSingularReplicaNode(dbsNode, fix.dbIndex)
			if err != nil {
				return nil, err
			}
			edit, err := planMappingRegionEdit(current, lineStarts, eol, repNode, fix.targetRegion)
			if err != nil {
				return nil, fmt.Errorf("db entry %d: %w", fix.dbIndex, err)
			}
			edits = append(edits, edit)
		}
		current, err = applyByteSpanEdits(current, edits)
		if err != nil {
			return nil, err
		}
	}

	return current, nil
}

func validateEditableDBNode(dbsNode *yaml.Node, dbIndex int) (*yaml.Node, error) {
	if dbIndex < 0 || dbIndex >= len(dbsNode.Content) {
		return nil, fmt.Errorf("db index %d out of range in YAML document", dbIndex)
	}
	dbNode := dbsNode.Content[dbIndex]
	if dbNode.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("refusing to rewrite non-mapping db entry %d (aliases and templates are not modified automatically)", dbIndex)
	}
	if dbNode.Anchor != "" {
		return nil, fmt.Errorf("refusing to rewrite anchored db entry %d (&%s)", dbIndex, dbNode.Anchor)
	}
	if findMappingValue(dbNode, "<<") != nil {
		return nil, fmt.Errorf("refusing to rewrite db entry %d using YAML merge key (<<)", dbIndex)
	}
	return dbNode, nil
}

func findEditableSingularReplicaNode(dbsNode *yaml.Node, dbIndex int) (*yaml.Node, error) {
	dbNode, err := validateEditableDBNode(dbsNode, dbIndex)
	if err != nil {
		return nil, err
	}
	repNode, err := findUniqueMappingValue(dbNode, "replica")
	if err != nil {
		return nil, fmt.Errorf("db entry %d: %w", dbIndex, err)
	}
	if repNode == nil || repNode.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("refusing to rewrite non-mapping replica in db entry %d (aliases and templates are not modified automatically)", dbIndex)
	}
	if repNode.Anchor != "" {
		return nil, fmt.Errorf("refusing to rewrite anchored replica mapping in db entry %d (&%s)", dbIndex, repNode.Anchor)
	}
	if findMappingValue(repNode, "<<") != nil {
		return nil, fmt.Errorf("refusing to rewrite replica using YAML merge key (<<) in db entry %d", dbIndex)
	}
	return repNode, nil
}

func decodeSingleYAMLDBsNode(raw []byte) (*yaml.Node, error) {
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
	if root.Anchor != "" {
		return nil, fmt.Errorf("refusing to rewrite anchored root mapping (&%s)", root.Anchor)
	}
	if findMappingValue(root, "<<") != nil {
		return nil, fmt.Errorf("refusing to rewrite root mapping using YAML merge key (<<)")
	}
	dbsNode, err := findUniqueMappingValue(root, "dbs")
	if err != nil {
		return nil, err
	}
	if dbsNode == nil || dbsNode.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("no dbs sequence found in config")
	}
	if dbsNode.Anchor != "" {
		return nil, fmt.Errorf("refusing to rewrite anchored dbs sequence (&%s)", dbsNode.Anchor)
	}
	return dbsNode, nil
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

func findUniqueMappingValue(mapping *yaml.Node, key string) (*yaml.Node, error) {
	_, _, val, err := findUniqueMappingEntry(mapping, key)
	return val, err
}

func computeLineStarts(raw []byte) []int {
	starts := []int{0}
	for i, b := range raw {
		if b == '\n' {
			starts = append(starts, i+1)
		}
	}
	return starts
}

func detectLineEnding(raw []byte) string {
	if bytes.Contains(raw, []byte("\r\n")) {
		return "\r\n"
	}
	return "\n"
}

var utf8BOM = []byte{0xEF, 0xBB, 0xBF}

func lineColOffset(raw []byte, lineStarts []int, line, col int) (int, error) {
	if line < 1 || line > len(lineStarts) || col < 1 {
		return 0, fmt.Errorf("YAML position %d:%d out of range", line, col)
	}
	off := lineStarts[line-1]
	if line == 1 && bytes.HasPrefix(raw, utf8BOM) {
		off += len(utf8BOM)
	}
	lineEnd := len(raw)
	if line < len(lineStarts) {
		lineEnd = lineStarts[line]
	}
	for range col - 1 {
		if off >= lineEnd || raw[off] == '\n' {
			return 0, fmt.Errorf("YAML position %d:%d exceeds line length", line, col)
		}
		_, size := utf8.DecodeRune(raw[off:lineEnd])
		if size <= 0 {
			return 0, fmt.Errorf("YAML position %d:%d invalid UTF-8", line, col)
		}
		off += size
	}
	if off < 0 || off > len(raw) {
		return 0, fmt.Errorf("YAML offset %d out of range", off)
	}
	return off, nil
}

func planMappingRegionEdit(raw []byte, lineStarts []int, eol string, mapping *yaml.Node, value string) (byteSpanEdit, error) {
	_, keyNode, valNode, err := findUniqueMappingEntry(mapping, "region")
	if err != nil {
		return byteSpanEdit{}, err
	}

	if valNode != nil {
		if valNode.Kind != yaml.ScalarNode {
			return byteSpanEdit{}, fmt.Errorf("refusing to overwrite non-scalar region value (aliases are not modified automatically)")
		}
		if valNode.Anchor != "" {
			return byteSpanEdit{}, fmt.Errorf("refusing to overwrite anchored region value (&%s)", valNode.Anchor)
		}
		if strings.Contains(valNode.Value, "$") {
			return byteSpanEdit{}, fmt.Errorf("refusing to overwrite templated region value %q; update the environment variable or pin region manually", valNode.Value)
		}
		if valNode.Style&(yaml.LiteralStyle|yaml.FoldedStyle) != 0 {
			return byteSpanEdit{}, fmt.Errorf("refusing to overwrite block-scalar region value")
		}
		return planScalarReplaceEdit(raw, lineStarts, keyNode, valNode, value, mapping.Style&yaml.FlowStyle != 0)
	}

	if mapping.Style&yaml.FlowStyle != 0 {
		return planFlowMappingInsertEdit(raw, lineStarts, mapping, value)
	}
	return planBlockMappingInsertEdit(raw, lineStarts, eol, mapping, value)
}

func planScalarReplaceEdit(raw []byte, lineStarts []int, keyNode, valNode *yaml.Node, value string, inFlow bool) (byteSpanEdit, error) {
	// Empty value such as "region:" (decoded as !!null with empty value).
	if valNode.Tag == "!!null" && valNode.Value == "" && valNode.Style == 0 {
		keyOff, err := lineColOffset(raw, lineStarts, keyNode.Line, keyNode.Column)
		if err != nil {
			return byteSpanEdit{}, err
		}
		colonIdx := bytes.IndexByte(raw[keyOff:], ':')
		if colonIdx < 0 {
			return byteSpanEdit{}, fmt.Errorf("cannot locate ':' after region key")
		}
		insertAt := keyOff + colonIdx + 1
		return byteSpanEdit{start: insertAt, end: insertAt, replacement: " " + value}, nil
	}

	start, err := lineColOffset(raw, lineStarts, valNode.Line, valNode.Column)
	if err != nil {
		return byteSpanEdit{}, err
	}
	start = skipYAMLTag(raw, start)

	switch {
	case valNode.Style&yaml.SingleQuotedStyle != 0:
		end, err := findQuotedScalarEnd(raw, start, '\'')
		if err != nil {
			return byteSpanEdit{}, err
		}
		return byteSpanEdit{start: start, end: end, replacement: "'" + value + "'"}, nil

	case valNode.Style&yaml.DoubleQuotedStyle != 0:
		end, err := findQuotedScalarEnd(raw, start, '"')
		if err != nil {
			return byteSpanEdit{}, err
		}
		return byteSpanEdit{start: start, end: end, replacement: `"` + value + `"`}, nil

	default:
		// Plain scalar: scan until line break, comment, or flow delimiter.
		end := start
		for end < len(raw) {
			b := raw[end]
			if b == '\r' || b == '\n' {
				break
			}
			if inFlow && (b == ',' || b == '}' || b == ']') {
				break
			}
			if b == '#' && end > start && (raw[end-1] == ' ' || raw[end-1] == '\t') {
				break
			}
			end++
		}
		for end > start && (raw[end-1] == ' ' || raw[end-1] == '\t') {
			end--
		}
		if end <= start {
			return byteSpanEdit{}, fmt.Errorf("cannot locate plain region scalar bounds")
		}
		return byteSpanEdit{start: start, end: end, replacement: value}, nil
	}
}

func planFlowMappingInsertEdit(raw []byte, lineStarts []int, mapping *yaml.Node, value string) (byteSpanEdit, error) {
	openOff, err := lineColOffset(raw, lineStarts, mapping.Line, mapping.Column)
	if err != nil {
		return byteSpanEdit{}, err
	}
	if openOff >= len(raw) || raw[openOff] != '{' {
		return byteSpanEdit{}, fmt.Errorf("expected '{' at flow replica mapping")
	}

	insertAt := openOff + 1
	insertion := "region: " + value
	if len(mapping.Content) > 0 {
		insertion += ", "
	}
	return byteSpanEdit{start: insertAt, end: insertAt, replacement: insertion}, nil
}

func planBlockMappingInsertEdit(raw []byte, lineStarts []int, eol string, mapping *yaml.Node, value string) (byteSpanEdit, error) {
	if len(mapping.Content) == 0 {
		return byteSpanEdit{}, fmt.Errorf("cannot insert region into empty block replica mapping")
	}
	firstKey := mapping.Content[0]
	indentCount := firstKey.Column - 1
	if indentCount < 0 {
		return byteSpanEdit{}, fmt.Errorf("invalid replica indentation")
	}
	firstKeyOff, err := lineColOffset(raw, lineStarts, firstKey.Line, firstKey.Column)
	if err != nil {
		return byteSpanEdit{}, err
	}
	indent := strings.Repeat(" ", indentCount)
	insertion := "region: " + value + eol + indent
	return byteSpanEdit{start: firstKeyOff, end: firstKeyOff, replacement: insertion}, nil
}

func findQuotedScalarEnd(raw []byte, start int, quote byte) (int, error) {
	if start < 0 || start >= len(raw) || raw[start] != quote {
		return 0, fmt.Errorf("expected %q-quoted scalar", quote)
	}
	i := start + 1
	for i < len(raw) {
		if quote == '\'' {
			if raw[i] == '\'' {
				if i+1 < len(raw) && raw[i+1] == '\'' {
					i += 2
					continue
				}
				return i + 1, nil
			}
		} else {
			if raw[i] == '\\' {
				i += 2
				continue
			}
			if raw[i] == '"' {
				return i + 1, nil
			}
		}
		i++
	}
	return 0, fmt.Errorf("unterminated %q-quoted scalar", quote)
}

func applyByteSpanEdits(raw []byte, edits []byteSpanEdit) ([]byte, error) {
	sorted := append([]byteSpanEdit(nil), edits...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].start != sorted[j].start {
			return sorted[i].start < sorted[j].start
		}
		return sorted[i].end < sorted[j].end
	})

	delta := 0
	for i, e := range sorted {
		if e.start < 0 || e.end < e.start || e.end > len(raw) {
			return nil, fmt.Errorf("invalid YAML edit span [%d:%d]", e.start, e.end)
		}
		if i > 0 && sorted[i-1].end > e.start {
			return nil, fmt.Errorf("overlapping YAML edits detected")
		}
		delta += len(e.replacement) - (e.end - e.start)
	}

	out := make([]byte, 0, max(0, len(raw)+delta))
	cursor := 0
	for _, e := range sorted {
		out = append(out, raw[cursor:e.start]...)
		out = append(out, e.replacement...)
		cursor = e.end
	}
	out = append(out, raw[cursor:]...)
	return out, nil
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
			dbPath:      dbCfg.Path,
			dbDir:       dbCfg.Dir,
			bucket:      client.Bucket,
			path:        client.Path,
			region:      client.Region,
			endpoint:    client.Endpoint,
		}
	}
	return snaps, nil
}

func verifyFixedConfig(original, updated []byte, expandEnv bool, before map[[2]int]replicaSnapshot, fixes []replicaFix, replicasFixes []replicasFix, nameFixes []replicaNameFix) error {
	afterCfg, err := ParseConfigNoLog(bytes.NewReader(updated), expandEnv)
	if err != nil {
		return fmt.Errorf("reparse updated config: %w", err)
	}
	if err := verifyMigratedReplicas(afterCfg, replicasFixes); err != nil {
		return err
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
	migratedDBs := make(map[int]bool, len(replicasFixes))
	for _, fx := range replicasFixes {
		migratedDBs[fx.dbIndex] = true
	}

	for key, prev := range before {
		afterKey := key
		if prev.legacyIndex == 0 && migratedDBs[prev.dbIndex] {
			afterKey = [2]int{prev.dbIndex, -1}
		}
		cur, ok := after[afterKey]
		if !ok {
			return fmt.Errorf("replica %v missing after update", key)
		}
		if cur.dbPath != prev.dbPath || cur.dbDir != prev.dbDir || cur.bucket != prev.bucket || cur.path != prev.path || cur.endpoint != prev.endpoint {
			return fmt.Errorf("replica %v path/bucket/endpoint changed unexpectedly", key)
		}
		if wantRegion, isFixed := fixedTargets[key]; isFixed {
			if cur.region != wantRegion {
				return fmt.Errorf("replica %v region = %q after update, want %q", key, cur.region, wantRegion)
			}
		} else if cur.region != prev.region {
			return fmt.Errorf("unrelated replica %v region changed (%q -> %q)", key, prev.region, cur.region)
		}
	}

	// Verify full YAML semantic preservation across both literal (unexpanded)
	// and synthetic alternate environment expansion so escaped literal dollar
	// signs (such as \x24VAR or \u0024VAR) or unrelated fields can never drift.
	if err := verifyRawYAMLSemanticsUnchanged(original, updated, false, nil, fixes, replicasFixes, nameFixes); err != nil {
		return err
	}
	if expandEnv {
		if err := verifyRawYAMLSemanticsUnchanged(original, updated, true, os.Getenv, fixes, replicasFixes, nameFixes); err != nil {
			return err
		}
		probeGetenv := func(k string) string {
			return "__LITESTREAM_DOCTOR_PROBE_" + k + "__"
		}
		if err := verifyRawYAMLSemanticsUnchanged(original, updated, true, probeGetenv, fixes, replicasFixes, nameFixes); err != nil {
			return err
		}
	}
	return nil
}

func verifyRawYAMLSemanticsUnchanged(original, updated []byte, expandEnv bool, getenv func(string) string, fixes []replicaFix, replicasFixes []replicasFix, nameFixes []replicaNameFix) error {
	origBytes, updBytes := original, updated
	if expandEnv {
		origBytes = []byte(expandConfigEnvWithLookup(string(original), getenv))
		updBytes = []byte(expandConfigEnvWithLookup(string(updated), getenv))
	}

	var origDoc, updDoc any
	if err := yamlv2.Unmarshal(origBytes, &origDoc); err != nil {
		return fmt.Errorf("decode original YAML for verification: %w", err)
	}
	if err := yamlv2.Unmarshal(updBytes, &updDoc); err != nil {
		return fmt.Errorf("decode updated YAML for verification: %w", err)
	}

	// Normalize only the expected fixed replica region fields, migrated
	// replicas: lists, and removed deprecated replica.name keys before deep
	// comparison.
	for _, fx := range fixes {
		if err := setDecodedReplicaRegion(origDoc, fx.dbIndex, fx.legacyIndex, fx.targetRegion); err != nil {
			return fmt.Errorf("normalize original YAML for verification: %w", err)
		}
	}
	for _, fx := range replicasFixes {
		if err := migrateDecodedReplicasToReplica(origDoc, fx.dbIndex); err != nil {
			return fmt.Errorf("normalize original YAML for verification: %w", err)
		}
	}
	for _, fx := range nameFixes {
		if err := deleteDecodedReplicaName(origDoc, fx.dbIndex); err != nil {
			return fmt.Errorf("normalize original YAML for verification: %w", err)
		}
		if hasDeprecatedReplicaName(updDoc, fx.dbIndex, -1) {
			return fmt.Errorf("db entry %d still has deprecated replica 'name' key after fix", fx.dbIndex)
		}
	}
	if !reflect.DeepEqual(origDoc, updDoc) {
		return fmt.Errorf("updated config changed unrelated YAML semantics; refusing to write")
	}
	return nil
}

func findDecodedReplicaMap(doc any, dbIndex, legacyIndex int) (map[any]any, error) {
	root, ok := doc.(map[any]any)
	if !ok {
		return nil, fmt.Errorf("unexpected root YAML type %T", doc)
	}
	dbs, ok := root["dbs"].([]any)
	if !ok || dbIndex < 0 || dbIndex >= len(dbs) {
		return nil, fmt.Errorf("db index %d not found in decoded YAML", dbIndex)
	}
	dbMap, ok := dbs[dbIndex].(map[any]any)
	if !ok {
		return nil, fmt.Errorf("db entry %d is not a mapping", dbIndex)
	}
	var repMap map[any]any
	if legacyIndex < 0 {
		repMap, ok = dbMap["replica"].(map[any]any)
	} else {
		reps, rok := dbMap["replicas"].([]any)
		if !rok || legacyIndex >= len(reps) {
			return nil, fmt.Errorf("replicas[%d] not found in db entry %d", legacyIndex, dbIndex)
		}
		repMap, ok = reps[legacyIndex].(map[any]any)
	}
	if !ok {
		return nil, fmt.Errorf("replica in db entry %d is not a mapping", dbIndex)
	}
	return repMap, nil
}

func setDecodedReplicaRegion(doc any, dbIndex, legacyIndex int, region string) error {
	repMap, err := findDecodedReplicaMap(doc, dbIndex, legacyIndex)
	if err != nil {
		return err
	}
	repMap["region"] = region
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

	// Recheck cancellation, file type/identity, permissions, ownership, and
	// contents immediately before applying ownership/permissions and renaming.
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
	if err := verifyFileOwnershipUnchanged(origInfo, curInfo, path); err != nil {
		return err
	}
	current, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !bytes.Equal(current, expectedOriginal) {
		return fmt.Errorf("config file %q changed during doctor run; aborting -fix", path)
	}

	if err := preserveFileOwnership(tmpName, origInfo); err != nil {
		return err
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

func formatDoctorNotes(f DoctorFinding) string {
	notes := f.Message
	if f.Suggestion != "" {
		if notes != "" {
			notes += " — " + f.Suggestion
		} else {
			notes = f.Suggestion
		}
	}
	return notes
}

func printDoctorReport(w io.Writer, report DoctorReport) error {
	var generalFindings, replicaFindings []DoctorFinding
	for _, f := range report.Findings {
		if f.DBPath == "" && f.Bucket == "" {
			generalFindings = append(generalFindings, f)
		} else {
			replicaFindings = append(replicaFindings, f)
		}
	}

	if len(generalFindings) > 0 {
		tw := tabwriter.NewWriter(w, 0, 8, 2, ' ', 0)
		if _, err := fmt.Fprintln(tw, "status\tscope\tnotes"); err != nil {
			return err
		}
		for _, f := range generalFindings {
			if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\n",
				strings.ToUpper(f.Status),
				doctorFindingScope(f),
				formatDoctorNotes(f),
			); err != nil {
				return err
			}
		}
		if err := tw.Flush(); err != nil {
			return err
		}
		if len(replicaFindings) == 0 {
			return nil
		}
		if _, err := fmt.Fprintln(w); err != nil {
			return err
		}
	}

	showListAccess := false
	for _, f := range replicaFindings {
		if f.ListAccess != "" {
			showListAccess = true
			break
		}
	}

	tw := tabwriter.NewWriter(w, 0, 8, 2, ' ', 0)
	header := "status\tpath\tbucket\tregion\tsource\tbucket_region\tnotes"
	if showListAccess {
		header = "status\tpath\tbucket\tregion\tsource\tbucket_region\tlist_access\tnotes"
	}
	if _, err := fmt.Fprintln(tw, header); err != nil {
		return err
	}
	for _, f := range replicaFindings {
		var err error
		if showListAccess {
			_, err = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
				strings.ToUpper(f.Status),
				f.DBPath,
				f.Bucket,
				f.EffectiveRegion,
				f.RegionSource,
				f.BucketRegion,
				f.ListAccess,
				formatDoctorNotes(f),
			)
		} else {
			_, err = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
				strings.ToUpper(f.Status),
				f.DBPath,
				f.Bucket,
				f.EffectiveRegion,
				f.RegionSource,
				f.BucketRegion,
				formatDoctorNotes(f),
			)
		}
		if err != nil {
			return err
		}
	}
	return tw.Flush()
}

func doctorFindingScope(f DoctorFinding) string {
	if strings.HasPrefix(f.Message, "legacy env ") {
		return "(env)"
	}
	return "(config)"
}

// Usage prints the help screen to STDOUT.
func (c *DoctorCommand) Usage() {
	fmt.Printf(`
The doctor command inspects a Litestream configuration for common issues
(such as unpinned S3 buckets relying on ambient AWS SDK settings, cross-region
mismatches, legacy file:// replica URL layouts, unrecognized YAML keys, and
legacy credential environment variables) and can optionally pin discovered S3
regions with -fix.

Usage:

	litestream doctor [arguments]

Arguments:

	-config PATH
	    Specifies the configuration file. Use "-" to read from standard input.
	    Defaults to %s

	-check-s3
	    Query S3 GetBucketLocation and ListObjectsV2 (MaxKeys=1) to verify
	    actual bucket regions, credentials, and regional access.

	-fix
	    Apply safe in-place fixes directly in the configuration file (pin
	    discovered S3 regions, migrate single-element deprecated replicas:
	    lists to singular replica:, and remove deprecated replica.name fields;
	    implies -check-s3). Preserves existing YAML comments and unrelated
	    environment variable placeholders; refuses multi-document files,
	    symlinks, YAML aliases/merges, and templated region values.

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
