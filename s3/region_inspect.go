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
	cfg, err := config.LoadDefaultConfig(ctx)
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

// LookupBucketRegion queries S3 GetBucketLocation for c.Bucket regardless of
// any ambient AWS SDK region. An empty location constraint maps to
// DefaultRegion ("us-east-1") and the legacy "EU" constraint maps to
// "eu-west-1". Invalid region values are rejected.
func (c *ReplicaClient) LookupBucketRegion(ctx context.Context) (string, error) {
	if c.Bucket == "" {
		return "", fmt.Errorf("s3: bucket name is required")
	}

	httpClient, err := c.newHTTPClient()
	if err != nil {
		return "", err
	}
	if transport, ok := httpClient.Transport.(*http.Transport); ok {
		defer transport.CloseIdleConnections()
	}

	configOpts := []func(*config.LoadOptions) error{
		config.WithRetryer(newTransportRetryer),
	}
	if c.AccessKeyID != "" && c.SecretAccessKey != "" {
		configOpts = append(configOpts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(c.AccessKeyID, c.SecretAccessKey, c.SessionToken),
		))
	}

	cfg, err := config.LoadDefaultConfig(ctx, configOpts...)
	if err != nil {
		return "", fmt.Errorf("s3: cannot load aws config for region lookup: %w", err)
	}
	cfg.Region = DefaultRegion

	s3Opts := []func(*s3.Options){
		func(o *s3.Options) {
			o.HTTPClient = httpClient
			o.UsePathStyle = c.ForcePathStyle
		},
	}
	c.configureEndpoint(&s3Opts)

	out, err := s3.NewFromConfig(cfg, s3Opts...).GetBucketLocation(ctx, &s3.GetBucketLocationInput{
		Bucket: aws.String(c.Bucket),
	})
	if err != nil {
		return "", err
	}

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
		return "", fmt.Errorf("s3: invalid bucket location constraint %q", out.LocationConstraint)
	}
	return region, nil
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
