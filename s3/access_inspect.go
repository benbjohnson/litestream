package s3

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// BucketListAccessResult describes the outcome of a live ListObjectsV2 check.
type BucketListAccessResult struct {
	OK           bool
	Region       string // Effective region used to sign the request.
	BucketRegion string // Validated X-Amz-Bucket-Region response header, if observed.
	ErrorCode    string // S3/Smithy API error code, if any.
	HTTPStatus   int    // HTTP status code from the response, if any.
	Err          error  // Underlying error when OK is false.
}

// CheckBucketListAccess performs a lightweight ListObjectsV2 (MaxKeys=1) call
// against c.Bucket using the given region (falling back to c.Region, the active
// AWS SDK region, or DefaultRegion) to verify credentials, permissions, and
// regional endpoint/SCP compatibility. When c.Path is set, Prefix is scoped to
// the replica path so prefix-restricted IAM policies succeed.
func (c *ReplicaClient) CheckBucketListAccess(ctx context.Context, region string) BucketListAccessResult {
	if c.Bucket == "" {
		return BucketListAccessResult{
			Region: region,
			Err:    fmt.Errorf("s3: bucket name is required"),
		}
	}

	httpClient, err := c.newHTTPClient()
	if err != nil {
		return BucketListAccessResult{Region: region, Err: err}
	}
	if transport, ok := httpClient.Transport.(*http.Transport); ok {
		defer transport.CloseIdleConnections()
	}

	baseTransport := httpClient.Transport
	if baseTransport == nil {
		baseTransport = http.DefaultTransport
	}
	capture := &bucketRegionCaptureTransport{base: baseTransport}
	listHTTPClient := *httpClient
	listHTTPClient.Transport = capture

	selectedRegion := region
	if selectedRegion == "" {
		selectedRegion = c.Region
	}

	configOpts := []func(*config.LoadOptions) error{
		config.WithRetryer(newTransportRetryer),
	}
	if selectedRegion != "" {
		configOpts = append(configOpts, config.WithRegion(selectedRegion))
	}
	if c.AccessKeyID != "" && c.SecretAccessKey != "" {
		configOpts = append(configOpts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(c.AccessKeyID, c.SecretAccessKey, c.SessionToken),
		))
	}

	cfg, err := config.LoadDefaultConfig(ctx, configOpts...)
	if err != nil {
		return BucketListAccessResult{
			Region: selectedRegion,
			Err:    fmt.Errorf("s3: cannot load aws config for list access check: %w", err),
		}
	}
	if cfg.Region == "" {
		cfg.Region = DefaultRegion
	}

	s3Opts := []func(*s3.Options){
		func(o *s3.Options) {
			o.HTTPClient = &listHTTPClient
			o.UsePathStyle = c.ForcePathStyle
			o.UseARNRegion = true
			o.APIOptions = append(o.APIOptions, c.middlewareOption())
		},
	}
	if c.Endpoint != "" {
		s3Opts = append(s3Opts, func(o *s3.Options) {
			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
			o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		})
	}
	c.configureEndpoint(&s3Opts)

	input := &s3.ListObjectsV2Input{
		Bucket:  aws.String(c.Bucket),
		MaxKeys: aws.Int32(1),
	}
	if c.Path != "" {
		input.Prefix = aws.String(strings.TrimSuffix(c.Path, "/") + "/")
	}

	_, err = s3.NewFromConfig(cfg, s3Opts...).ListObjectsV2(ctx, input)
	res := BucketListAccessResult{
		OK:     err == nil,
		Region: cfg.Region,
		Err:    err,
	}
	if capture.region != "" && isValidRegion(capture.region) {
		res.BucketRegion = capture.region
	}
	if err != nil {
		if apiErr, ok := errors.AsType[smithy.APIError](err); ok {
			res.ErrorCode = apiErr.ErrorCode()
		}
		if respErr, ok := errors.AsType[*smithyhttp.ResponseError](err); ok {
			res.HTTPStatus = respErr.HTTPStatusCode()
		}
	}
	return res
}

// IsAccessDeniedError reports whether err represents an S3 AccessDenied /
// Forbidden authorization failure (for example, an AWS SCP or least-privilege
// IAM policy denying GetBucketLocation). Specific credential errors such as
// InvalidAccessKeyId or SignatureDoesNotMatch return false.
func IsAccessDeniedError(err error) bool {
	if err == nil {
		return false
	}
	if apiErr, ok := errors.AsType[smithy.APIError](err); ok {
		switch apiErr.ErrorCode() {
		case "AccessDenied", "Forbidden":
			return true
		default:
			return false
		}
	}
	if respErr, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && respErr.HTTPStatusCode() == http.StatusForbidden {
		return true
	}
	return false
}

// FormatAccessError returns a concise operator-facing summary of a failed
// BucketListAccessResult, highlighting S3 API error codes and HTTP statuses.
func FormatAccessError(res BucketListAccessResult) string {
	if res.OK {
		return ""
	}
	if res.ErrorCode != "" && res.HTTPStatus != 0 {
		return fmt.Sprintf("%s (HTTP %d)", res.ErrorCode, res.HTTPStatus)
	}
	if res.ErrorCode != "" {
		return res.ErrorCode
	}
	if res.HTTPStatus != 0 {
		return fmt.Sprintf("HTTP %d", res.HTTPStatus)
	}
	if res.Err != nil {
		return res.Err.Error()
	}
	return "unknown S3 error"
}
