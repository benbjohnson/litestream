package s3

import (
	"context"
	"fmt"
	"net/http"
	"os"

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
		return cfg.Region, "aws-profile:default", nil
	}
}

// LookupBucketRegion queries S3 GetBucketLocation for c.Bucket regardless of
// any ambient AWS SDK region. An empty location constraint maps to
// DefaultRegion ("us-east-1") and the legacy "EU" constraint maps to
// "eu-west-1".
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
		},
	}
	c.configureEndpoint(&s3Opts)

	out, err := s3.NewFromConfig(cfg, s3Opts...).GetBucketLocation(ctx, &s3.GetBucketLocationInput{
		Bucket: aws.String(c.Bucket),
	})
	if err != nil {
		return "", err
	}

	switch string(out.LocationConstraint) {
	case "":
		return DefaultRegion, nil
	case "EU":
		return "eu-west-1", nil
	default:
		return string(out.LocationConstraint), nil
	}
}
