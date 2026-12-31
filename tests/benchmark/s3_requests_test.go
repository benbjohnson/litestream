package benchmark_test

import (
	"testing"

	"github.com/benbjohnson/litestream/tests/benchmark"
)

func TestParseS3RequestCounts(t *testing.T) {
	t.Parallel()

	logOutput := `
SDK 2026/12/29 12:00:00 DEBUG Request
GET /my-bucket?list-type=2&prefix=bench%2Fltx%2F0%2F HTTP/1.1
Host: s3.us-east-1.amazonaws.com
User-Agent: aws-sdk-go-v2/1.41.5

SDK 2026/12/29 12:00:00 DEBUG Request
GET /my-bucket?list-type=2&prefix=bench%2Fltx%2F9%2F HTTP/1.1
Host: s3.us-east-1.amazonaws.com

SDK 2026/12/29 12:00:01 DEBUG Request
GET /my-bucket/bench/ltx/9/0000000000000001-0000000000000001.ltx HTTP/1.1
Host: s3.us-east-1.amazonaws.com

SDK 2026/12/29 12:00:02 DEBUG Request
PUT /my-bucket/bench/ltx/0/0000000000000002-0000000000000002.ltx HTTP/1.1
Host: s3.us-east-1.amazonaws.com

SDK 2026/12/29 12:00:03 DEBUG Request
HEAD /my-bucket/bench/ltx/9/0000000000000001-0000000000000001.ltx HTTP/1.1
Host: s3.us-east-1.amazonaws.com

SDK 2026/12/29 12:00:04 DEBUG Request
POST /my-bucket/bench/ltx/9/0000000000000001-0000000000000001.ltx?uploads= HTTP/1.1
Host: s3.us-east-1.amazonaws.com

SDK 2026/12/29 12:00:05 DEBUG Request
DELETE /my-bucket/bench/ltx/0/0000000000000002-0000000000000002.ltx HTTP/1.1
Host: s3.us-east-1.amazonaws.com

SDK 2026/12/29 12:00:06 DEBUG Request
GET /my-bucket?delimiter=%2F&prefix=generations%2F HTTP/1.1
Host: s3.us-east-1.amazonaws.com
`

	got := benchmark.ParseS3RequestCounts(logOutput)
	want := benchmark.S3RequestCounts{
		Total:  8,
		List:   3,
		Get:    1,
		Put:    1,
		Head:   1,
		Post:   1,
		Delete: 1,
	}
	if got != want {
		t.Fatalf("ParseS3RequestCounts() = %+v, want %+v", got, want)
	}
}
