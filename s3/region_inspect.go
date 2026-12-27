package s3

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// ResolveSDKRegion returns the ambient AWS region that config.LoadDefaultConfig
// selects along with a human-readable source label ("AWS_REGION",
// "AWS_DEFAULT_REGION", "aws-profile:<name>", or "" when unset).
func ResolveSDKRegion(ctx context.Context) (region, source string, err error) {
	return (&ReplicaClient{}).ResolveSDKRegion(ctx)
}

// ResolveSDKRegion returns the ambient AWS region that config.LoadDefaultConfig
// selects for this replica client (honoring static YAML credentials when set,
// matching findBucketRegionWithHTTPClient) along with a human-readable source
// label ("AWS_REGION", "AWS_DEFAULT_REGION", "aws-profile:<name>", or "" when unset).
func (c *ReplicaClient) ResolveSDKRegion(ctx context.Context) (region, source string, err error) {
	var configOpts []func(*config.LoadOptions) error
	if c.AccessKeyID != "" && c.SecretAccessKey != "" {
		configOpts = append(configOpts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(c.AccessKeyID, c.SecretAccessKey, c.SessionToken),
		))
	}

	cfg, err := config.LoadDefaultConfig(ctx, configOpts...)
	if err != nil {
		return "", "", fmt.Errorf("s3: cannot load aws config: %w", err)
	}
	if cfg.Region == "" {
		return "", "", nil
	}
	switch {
	case os.Getenv("AWS_REGION") != "":
		return cfg.Region, "AWS_REGION", nil
	case os.Getenv("AWS_DEFAULT_REGION") != "":
		return cfg.Region, "AWS_DEFAULT_REGION", nil
	default:
		if profile := os.Getenv("AWS_PROFILE"); profile != "" {
			return cfg.Region, "aws-profile:" + profile, nil
		}
		if profile := os.Getenv("AWS_DEFAULT_PROFILE"); profile != "" {
			return cfg.Region, "aws-profile:" + profile, nil
		}
		return cfg.Region, "aws-profile:default", nil
	}
}

// BucketRegionLookupResult describes the outcome of looking up a bucket's
// region, including whether GetBucketLocation failed and HeadBucket supplied
// the region from its X-Amz-Bucket-Region response header.
type BucketRegionLookupResult struct {
	Region           string
	FromHeadFallback bool
	LocationErr      error
}

// LookupBucketRegion queries S3 for c.Bucket's region, starting in c.Region or
// the active AWS SDK region when available (falling back to DefaultRegion only
// when neither is set) so non-commercial partitions (such as us-gov-* and cn-*)
// and us-east-1-restricted accounts are not forced to sign against commercial
// us-east-1. If GetBucketLocation fails, it falls back to HeadBucket within the
// same region/partition and reads the X-Amz-Bucket-Region response header.
// An empty location constraint maps to DefaultRegion ("us-east-1") and the
// legacy "EU" constraint maps to "eu-west-1". Invalid region values are rejected.
func (c *ReplicaClient) LookupBucketRegion(ctx context.Context) (string, error) {
	res, err := c.LookupBucketRegionDetail(ctx)
	if err != nil {
		return "", err
	}
	return res.Region, nil
}

// LookupBucketRegionDetail is like LookupBucketRegion but also reports whether
// GetBucketLocation failed and the region was recovered via HeadBucket fallback.
func (c *ReplicaClient) LookupBucketRegionDetail(ctx context.Context) (BucketRegionLookupResult, error) {
	if c.Bucket == "" {
		return BucketRegionLookupResult{}, fmt.Errorf("s3: bucket name is required")
	}

	httpClient, err := c.newHTTPClient()
	if err != nil {
		return BucketRegionLookupResult{}, err
	}
	if transport, ok := httpClient.Transport.(*http.Transport); ok {
		defer transport.CloseIdleConnections()
	}

	configOpts := []func(*config.LoadOptions) error{
		config.WithRetryer(newTransportRetryer),
	}
	if c.Region != "" {
		configOpts = append(configOpts, config.WithRegion(c.Region))
	}
	if c.AccessKeyID != "" && c.SecretAccessKey != "" {
		configOpts = append(configOpts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(c.AccessKeyID, c.SecretAccessKey, c.SessionToken),
		))
	}

	cfg, err := config.LoadDefaultConfig(ctx, configOpts...)
	if err != nil {
		return BucketRegionLookupResult{}, fmt.Errorf("s3: cannot load aws config for region lookup: %w", err)
	}
	if cfg.Region == "" {
		cfg.Region = DefaultRegion
	}

	s3Opts := []func(*s3.Options){
		func(o *s3.Options) {
			o.HTTPClient = httpClient
			o.UsePathStyle = c.ForcePathStyle
			o.UseARNRegion = true
		},
	}
	c.configureEndpoint(&s3Opts)

	out, err := s3.NewFromConfig(cfg, s3Opts...).GetBucketLocation(ctx, &s3.GetBucketLocationInput{
		Bucket: aws.String(c.Bucket),
	})
	if err == nil {
		var region string
		switch strings.TrimSpace(string(out.LocationConstraint)) {
		case "":
			region = DefaultRegion
		case "EU":
			region = "eu-west-1"
		default:
			region = strings.TrimSpace(string(out.LocationConstraint))
		}
		if !isValidRegion(region) {
			return BucketRegionLookupResult{}, fmt.Errorf("s3: invalid bucket location constraint %q", out.LocationConstraint)
		}
		return BucketRegionLookupResult{Region: region}, nil
	}

	// Fall back to HeadBucket within the same partition/region and inspect the
	// X-Amz-Bucket-Region response header (returned by S3 even on 301/403).
	if ctx.Err() == nil {
		if region, ok := c.lookupBucketRegionViaHead(ctx, cfg, httpClient); ok {
			return BucketRegionLookupResult{
				Region:           region,
				FromHeadFallback: true,
				LocationErr:      err,
			}, nil
		}
	}
	return BucketRegionLookupResult{LocationErr: err}, err
}

type bucketRegionCaptureTransport struct {
	base   http.RoundTripper
	region string
}

func (t *bucketRegionCaptureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if resp != nil {
		if r := strings.TrimSpace(resp.Header.Get("X-Amz-Bucket-Region")); r != "" {
			t.region = r
		}
	}
	return resp, err
}

func (c *ReplicaClient) lookupBucketRegionViaHead(ctx context.Context, cfg aws.Config, httpClient *http.Client) (string, bool) {
	baseTransport := httpClient.Transport
	if baseTransport == nil {
		baseTransport = http.DefaultTransport
	}
	capture := &bucketRegionCaptureTransport{base: baseTransport}
	headHTTPClient := *httpClient
	headHTTPClient.Transport = capture

	s3Opts := []func(*s3.Options){
		func(o *s3.Options) {
			o.HTTPClient = &headHTTPClient
			o.UsePathStyle = c.ForcePathStyle
			o.UseARNRegion = true
		},
	}
	c.configureEndpoint(&s3Opts)

	out, err := s3.NewFromConfig(cfg, s3Opts...).HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(c.Bucket),
	})
	var region string
	if err == nil && out != nil && out.BucketRegion != nil {
		region = strings.TrimSpace(*out.BucketRegion)
	}
	if region == "" {
		region = capture.region
	}
	if region == "" || !isValidRegion(region) {
		return "", false
	}
	return region, true
}

// isValidRegion reports whether s is a syntactically valid AWS region DNS label
// (lowercase ASCII letters, digits, and interior hyphens, up to 63 bytes).
func isValidRegion(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		isAlnum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if !isAlnum && (c != '-' || i == 0 || i == len(s)-1) {
			return false
		}
	}
	return true
}
