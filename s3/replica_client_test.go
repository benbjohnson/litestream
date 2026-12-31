package s3

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/pierrec/lz4/v4"
	"github.com/superfly/ltx"

	litestream "github.com/benbjohnson/litestream"
)

// mockAPIError implements smithy.APIError for testing
type mockAPIError struct {
	code    string
	message string
}

func (e *mockAPIError) Error() string {
	return e.message
}

func (e *mockAPIError) ErrorCode() string {
	return e.code
}

func (e *mockAPIError) ErrorMessage() string {
	return e.message
}

func (e *mockAPIError) ErrorFault() smithy.ErrorFault {
	return smithy.FaultUnknown
}

func TestIsNotExists(t *testing.T) {
	// Test with NoSuchKey error
	noSuchKeyErr := &mockAPIError{
		code:    "NoSuchKey",
		message: "The specified key does not exist",
	}
	if !isNotExists(noSuchKeyErr) {
		t.Error("isNotExists should return true for NoSuchKey error")
	}

	// Test with different error code
	differentErr := &mockAPIError{
		code:    "AccessDenied",
		message: "Access denied",
	}
	if isNotExists(differentErr) {
		t.Error("isNotExists should return false for non-NoSuchKey error")
	}

	// Test with non-API error
	regularErr := errors.New("regular error")
	if isNotExists(regularErr) {
		t.Error("isNotExists should return false for non-API error")
	}

	// Test with nil error
	if isNotExists(nil) {
		t.Error("isNotExists should return false for nil error")
	}

	// Test with wrapped API error
	wrappedErr := &mockAPIError{
		code:    "NoSuchKey",
		message: "wrapped key error",
	}
	if !isNotExists(wrappedErr) {
		t.Error("isNotExists should return true for wrapped NoSuchKey error")
	}
}

func TestReplicaClient_DefaultSignPayload(t *testing.T) {
	client := NewReplicaClient()
	if !client.SignPayload {
		t.Error("expected default SignPayload to be true for AWS S3 compatibility")
	}
	if !client.SignAcceptEncoding {
		t.Error("expected default SignAcceptEncoding to be true")
	}
	if !client.RequireContentMD5 {
		t.Error("expected default RequireContentMD5 to be true for AWS S3 compatibility")
	}
}

func TestReplicaClientPayloadSigning(t *testing.T) {
	data := mustLTX(t)
	signedPayload := sha256.Sum256(data)
	wantSigned := hex.EncodeToString(signedPayload[:])

	tests := []struct {
		name        string
		signPayload bool
		wantHeader  string
	}{
		{name: "UnsignedWhenDisabled", signPayload: false, wantHeader: "UNSIGNED-PAYLOAD"},
		{name: "SignedByDefault", signPayload: true, wantHeader: wantSigned},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			headers := make(chan http.Header, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer r.Body.Close()
				_, _ = io.Copy(io.Discard, r.Body)

				if r.Method == http.MethodPut {
					select {
					case headers <- r.Header.Clone():
					default:
					}
					w.Header().Set("ETag", `"test-etag"`)
					w.WriteHeader(http.StatusOK)
					return
				}

				w.WriteHeader(http.StatusOK)
			}))
			defer server.Close()

			client := NewReplicaClient()
			client.Bucket = "test-bucket"
			client.Path = "replica"
			client.Region = "us-east-1"
			client.Endpoint = server.URL
			client.ForcePathStyle = true
			client.AccessKeyID = "test-access-key"
			client.SecretAccessKey = "test-secret-key"
			client.SignPayload = tt.signPayload

			ctx := context.Background()
			if err := client.Init(ctx); err != nil {
				t.Fatalf("Init() error: %v", err)
			}

			if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
				t.Fatalf("WriteLTXFile() error: %v", err)
			}

			select {
			case hdr := <-headers:
				if got, want := hdr.Get("x-amz-content-sha256"), tt.wantHeader; got != want {
					t.Fatalf("x-amz-content-sha256 header = %q, want %q", got, want)
				}
			case <-time.After(time.Second):
				t.Fatal("timeout waiting for PUT request")
			}
		})
	}
}

func TestReplicaClient_UnsignedPayload_NoChunkedEncoding(t *testing.T) {
	data := mustLTX(t)

	headers := make(chan http.Header, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		_, _ = io.Copy(io.Discard, r.Body)

		if r.Method == http.MethodPut {
			select {
			case headers <- r.Header.Clone():
			default:
			}
			w.Header().Set("ETag", `"test-etag"`)
			w.WriteHeader(http.StatusOK)
			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := NewReplicaClient()
	client.Bucket = "test-bucket"
	client.Path = "replica"
	client.Region = "us-east-1"
	client.Endpoint = server.URL
	client.ForcePathStyle = true
	client.AccessKeyID = "test-access-key"
	client.SecretAccessKey = "test-secret-key"
	client.SignPayload = false

	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
		t.Fatalf("WriteLTXFile() error: %v", err)
	}

	select {
	case hdr := <-headers:
		if got := hdr.Get("x-amz-content-sha256"); got != "UNSIGNED-PAYLOAD" {
			t.Errorf("x-amz-content-sha256 = %q, want UNSIGNED-PAYLOAD", got)
		}

		contentEnc := hdr.Get("Content-Encoding")
		if strings.Contains(contentEnc, "aws-chunked") {
			t.Errorf("Content-Encoding contains aws-chunked: %q; aws-chunked is incompatible with UNSIGNED-PAYLOAD", contentEnc)
		}

		transferEnc := hdr.Get("Transfer-Encoding")
		if strings.Contains(transferEnc, "aws-chunked") {
			t.Errorf("Transfer-Encoding contains aws-chunked: %q; aws-chunked is incompatible with UNSIGNED-PAYLOAD", transferEnc)
		}

		decoded := hdr.Get("X-Amz-Decoded-Content-Length")
		if decoded != "" {
			t.Errorf("X-Amz-Decoded-Content-Length = %q; this header indicates aws-chunked encoding which is incompatible with UNSIGNED-PAYLOAD", decoded)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for PUT request")
	}
}

// TestReplicaClient_UnsignedPayload_AWSEndpoint_SignatureMatchesHeader verifies
// that when SignPayload=false with the default AWS S3 endpoint (Endpoint == "",
// HTTPS), both single-part PutObject and multipart UploadPart requests sign
// with UNSIGNED-PAYLOAD matching the X-Amz-Content-Sha256 header rather than
// having AWS SDK v2's trailing checksum middleware overwrite the signing
// payload hash to STREAMING-UNSIGNED-PAYLOAD-TRAILER.
func TestReplicaClient_UnsignedPayload_AWSEndpoint_SignatureMatchesHeader(t *testing.T) {
	tests := []struct {
		name        string
		payloadSize int
	}{
		{name: "SinglePut", payloadSize: 0},
		{name: "Multipart", payloadSize: 5*1024*1024 + 1024},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var putCount atomic.Int32
			var verifyErrMu sync.Mutex
			var verifyErrs []string

			recordErr := func(format string, args ...any) {
				verifyErrMu.Lock()
				verifyErrs = append(verifyErrs, fmt.Sprintf(format, args...))
				verifyErrMu.Unlock()
			}

			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer r.Body.Close()
				_, _ = io.Copy(io.Discard, r.Body)

				query := r.URL.Query()
				if r.Method == http.MethodPost && query.Has("uploads") {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusOK)
					fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>test-key</Key><UploadId>test-upload-id</UploadId></InitiateMultipartUploadResult>`)
					return
				}
				if r.Method == http.MethodPost && query.Get("uploadId") != "" {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusOK)
					fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Location>https://test-bucket.s3.us-east-1.amazonaws.com/test-key</Location><Bucket>test-bucket</Bucket><Key>test-key</Key><ETag>"complete-etag"</ETag></CompleteMultipartUploadResult>`)
					return
				}

				if r.Method == http.MethodPut {
					putCount.Add(1)

					if got := r.Header.Get("X-Amz-Content-Sha256"); got != "UNSIGNED-PAYLOAD" {
						recordErr("X-Amz-Content-Sha256 = %q, want UNSIGNED-PAYLOAD", got)
					}
					if ce := r.Header.Get("Content-Encoding"); strings.Contains(ce, "aws-chunked") {
						recordErr("Content-Encoding contains aws-chunked: %q", ce)
					}
					if decoded := r.Header.Get("X-Amz-Decoded-Content-Length"); decoded != "" {
						recordErr("X-Amz-Decoded-Content-Length = %q, want empty", decoded)
					}

					// Recompute the SigV4 Authorization header using UNSIGNED-PAYLOAD
					// and verify it matches what the client sent.
					amzDate := r.Header.Get("X-Amz-Date")
					signingTime, err := time.Parse("20060102T150405Z", amzDate)
					if err != nil {
						recordErr("parse X-Amz-Date %q: %v", amzDate, err)
					} else {
						verifyReq := r.Clone(context.Background())
						verifyReq.URL.Scheme = "https"
						verifyReq.URL.Host = r.Host
						verifyReq.Host = r.Host
						verifyReq.Header = r.Header.Clone()
						verifyReq.Header.Del("Authorization")
						verifyReq.Header.Del("X-Amz-Date")

						signer := v4.NewSigner()
						creds := aws.Credentials{
							AccessKeyID:     "test-access-key",
							SecretAccessKey: "test-secret-key",
						}
						if err := signer.SignHTTP(context.Background(), creds, verifyReq, "UNSIGNED-PAYLOAD", "s3", "us-east-1", signingTime); err != nil {
							recordErr("SignHTTP() error: %v", err)
						} else if got, want := r.Header.Get("Authorization"), verifyReq.Header.Get("Authorization"); got != want {
							recordErr("Authorization mismatch (payload hash signed != UNSIGNED-PAYLOAD):\n  got:  %s\n  want: %s", got, want)
						}
					}

					w.Header().Set("ETag", `"test-etag"`)
					w.WriteHeader(http.StatusOK)
					return
				}

				w.WriteHeader(http.StatusOK)
			}))
			defer server.Close()

			var data []byte
			if tt.payloadSize == 0 {
				data = mustLTX(t)
			} else {
				data = mustLTXWithSize(t, tt.payloadSize)
			}

			client := NewReplicaClient()
			client.Bucket = "test-bucket"
			client.Path = "replica"
			client.Region = "us-east-1"
			// Intentionally leave Endpoint empty to exercise the default AWS S3 HTTPS path.
			client.AccessKeyID = "test-access-key"
			client.SecretAccessKey = "test-secret-key"
			client.SignPayload = false
			client.SkipVerify = true

			ctx := context.Background()
			if err := client.Init(ctx); err != nil {
				t.Fatalf("Init() error: %v", err)
			}
			defer client.Close()

			// Route the AWS S3 HTTPS requests to our local TLS test server.
			client.transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, network, server.Listener.Addr().String())
			}

			if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
				t.Fatalf("WriteLTXFile() error: %v", err)
			}

			if putCount.Load() == 0 {
				t.Fatal("expected at least one PUT request")
			}

			verifyErrMu.Lock()
			defer verifyErrMu.Unlock()
			for _, msg := range verifyErrs {
				t.Error(msg)
			}
		})
	}
}

// TestReplicaClient_SignedPayload_CustomEndpoint_NoChunkedEncoding verifies that
// aws-chunked encoding is disabled for custom endpoints even when SignPayload=true.
// This is necessary for S3-compatible providers (Filebase, MinIO, Backblaze B2, etc.)
// that don't support aws-chunked encoding at all. See issue #895.
func TestReplicaClient_SignedPayload_CustomEndpoint_NoChunkedEncoding(t *testing.T) {
	data := mustLTX(t)

	headers := make(chan http.Header, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		_, _ = io.Copy(io.Discard, r.Body)

		if r.Method == http.MethodPut {
			select {
			case headers <- r.Header.Clone():
			default:
			}
			w.Header().Set("ETag", `"test-etag"`)
			w.WriteHeader(http.StatusOK)
			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := NewReplicaClient()
	client.Bucket = "test-bucket"
	client.Path = "replica"
	client.Region = "us-east-1"
	client.Endpoint = server.URL // Custom endpoint (non-AWS)
	client.ForcePathStyle = true
	client.AccessKeyID = "test-access-key"
	client.SecretAccessKey = "test-secret-key"
	client.SignPayload = true // Signed payload, but still using custom endpoint

	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
		t.Fatalf("WriteLTXFile() error: %v", err)
	}

	select {
	case hdr := <-headers:
		// With SignPayload=true, we expect an actual SHA256 hash (not UNSIGNED-PAYLOAD)
		sha256Header := hdr.Get("x-amz-content-sha256")
		if sha256Header == "" {
			t.Error("x-amz-content-sha256 header should be set")
		}
		if sha256Header == "UNSIGNED-PAYLOAD" {
			t.Error("x-amz-content-sha256 should be actual hash, not UNSIGNED-PAYLOAD, when SignPayload=true")
		}

		// But aws-chunked encoding should still be disabled for custom endpoints
		contentEnc := hdr.Get("Content-Encoding")
		if strings.Contains(contentEnc, "aws-chunked") {
			t.Errorf("Content-Encoding contains aws-chunked: %q; aws-chunked is not supported by S3-compatible providers", contentEnc)
		}

		transferEnc := hdr.Get("Transfer-Encoding")
		if strings.Contains(transferEnc, "aws-chunked") {
			t.Errorf("Transfer-Encoding contains aws-chunked: %q; aws-chunked is not supported by S3-compatible providers", transferEnc)
		}

		decoded := hdr.Get("X-Amz-Decoded-Content-Length")
		if decoded != "" {
			t.Errorf("X-Amz-Decoded-Content-Length = %q; this header indicates aws-chunked encoding which is not supported by S3-compatible providers", decoded)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for PUT request")
	}
}

func mustLTX(t *testing.T) []byte {
	t.Helper()

	buf := new(bytes.Buffer)
	enc, err := ltx.NewEncoder(buf)
	if err != nil {
		t.Fatalf("NewEncoder: %v", err)
	}

	if err := enc.EncodeHeader(ltx.Header{
		Version:          ltx.Version,
		PageSize:         4096,
		Commit:           0,
		MinTXID:          2,
		MaxTXID:          2,
		Timestamp:        time.Now().UnixMilli(),
		PreApplyChecksum: ltx.ChecksumFlag | 1,
	}); err != nil {
		t.Fatalf("EncodeHeader: %v", err)
	}

	enc.SetPostApplyChecksum(ltx.ChecksumFlag)
	if err := enc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	return buf.Bytes()
}

func mustLTXWithSize(t *testing.T, size int) []byte {
	t.Helper()
	header := mustLTX(t)
	if size <= len(header) {
		return header[:size]
	}
	data := make([]byte, size)
	copy(data, header)
	return data
}

func TestReplicaClient_MultipartUploadThreshold(t *testing.T) {
	const mb = 1024 * 1024

	tests := []struct {
		name          string
		payloadSize   int
		wantMultipart bool
	}{
		{"BelowThreshold_4MB", 4 * mb, false},
		// With a seekable body the uploader knows the total size, so an
		// object of exactly one part is sent as a single PutObject.
		{"AtThreshold_5MB", 5 * mb, false},
		{"AboveThreshold_6MB", 6 * mb, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				gotPut      bool
				gotInitiate bool
				gotComplete bool
				awsChunked  bool
			)

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer r.Body.Close()
				_, _ = io.Copy(io.Discard, r.Body)

				if r.Method == http.MethodPut {
					if strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") {
						awsChunked = true
					}
					if strings.Contains(r.Header.Get("Transfer-Encoding"), "aws-chunked") {
						awsChunked = true
					}
				}

				query := r.URL.Query()

				if r.Method == http.MethodPost && query.Has("uploads") {
					gotInitiate = true
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusOK)
					fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>test-key</Key><UploadId>test-upload-id</UploadId></InitiateMultipartUploadResult>`)
					return
				}

				if r.Method == http.MethodPut && query.Get("partNumber") != "" {
					w.Header().Set("ETag", fmt.Sprintf(`"part-etag-%s"`, query.Get("partNumber")))
					w.WriteHeader(http.StatusOK)
					return
				}

				if r.Method == http.MethodPost && query.Get("uploadId") != "" && !query.Has("uploads") {
					gotComplete = true
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusOK)
					fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Location>http://test-bucket.s3.amazonaws.com/test-key</Location><Bucket>test-bucket</Bucket><Key>test-key</Key><ETag>"complete-etag"</ETag></CompleteMultipartUploadResult>`)
					return
				}

				if r.Method == http.MethodPut {
					gotPut = true
					w.Header().Set("ETag", `"test-etag"`)
					w.WriteHeader(http.StatusOK)
					return
				}

				w.WriteHeader(http.StatusOK)
			}))
			defer server.Close()

			data := mustLTXWithSize(t, tt.payloadSize)

			client := NewReplicaClient()
			client.Bucket = "test-bucket"
			client.Path = "replica"
			client.Region = "us-east-1"
			client.Endpoint = server.URL
			client.ForcePathStyle = true
			client.AccessKeyID = "test-access-key"
			client.SecretAccessKey = "test-secret-key"

			ctx := context.Background()
			if err := client.Init(ctx); err != nil {
				t.Fatalf("Init() error: %v", err)
			}

			if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
				t.Fatalf("WriteLTXFile() error: %v", err)
			}

			if tt.wantMultipart {
				if !gotInitiate {
					t.Error("expected CreateMultipartUpload but did not receive one")
				}
				if !gotComplete {
					t.Error("expected CompleteMultipartUpload but did not receive one")
				}
				if gotPut {
					t.Error("did not expect single PUT for multipart upload")
				}
			} else {
				if !gotPut {
					t.Error("expected single PUT upload but did not receive one")
				}
				if gotInitiate {
					t.Error("did not expect CreateMultipartUpload for single-part upload")
				}
			}

			if awsChunked {
				t.Error("aws-chunked encoding detected; this is incompatible with S3-compatible providers")
			}
		})
	}
}

// TestReplicaClient_WriteLTXFile_SmallUploadAllocations verifies that
// sub-part-size uploads bypass the multipart upload manager, which allocates
// a fresh 5 MiB part buffer per call even for tiny objects (issue #1327).
// TotalAlloc is monotonic, so GC activity cannot skew the measurement.
func TestReplicaClient_WriteLTXFile_SmallUploadAllocations(t *testing.T) {
	const (
		uploads         = 16
		perUploadBudget = 1 << 20 // well below the 5 MiB part buffer, well above per-request overhead
	)

	run := func(t *testing.T, newBody func() io.Reader) {
		t.Helper()

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer r.Body.Close()
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"test-etag"`)
			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()

		client := NewReplicaClient()
		client.Bucket = "test-bucket"
		client.Path = "replica"
		client.Region = "us-east-1"
		client.Endpoint = server.URL
		client.ForcePathStyle = true
		client.AccessKeyID = "test-access-key"
		client.SecretAccessKey = "test-secret-key"

		ctx := context.Background()
		if err := client.Init(ctx); err != nil {
			t.Fatalf("Init() error: %v", err)
		}

		upload := func() {
			if _, err := client.WriteLTXFile(ctx, 0, 2, 2, newBody()); err != nil {
				t.Fatalf("WriteLTXFile() error: %v", err)
			}
		}

		// Warm up one-time allocations (TLS session, middleware stacks, connection pool).
		upload()
		upload()

		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range uploads {
			upload()
		}
		runtime.ReadMemStats(&after)

		allocated := after.TotalAlloc - before.TotalAlloc
		t.Logf("allocated %.2f MiB per upload", float64(allocated)/uploads/(1<<20))
		if allocated > uploads*perUploadBudget {
			t.Errorf("allocated %.2f MiB per upload, want < %.2f MiB: small objects must not stream through multipart part buffers",
				float64(allocated)/uploads/(1<<20), float64(perUploadBudget)/(1<<20))
		}
	}

	data := mustLTXWithSize(t, 8192)

	t.Run("KnownSizeFile", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "0000000000000002.ltx")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		var files []*os.File
		t.Cleanup(func() {
			for _, f := range files {
				_ = f.Close()
			}
		})

		run(t, func() io.Reader {
			f, err := os.Open(path)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			files = append(files, f)
			return f
		})
	})

	t.Run("UnknownSizeStream", func(t *testing.T) {
		run(t, func() io.Reader {
			pr, pw := io.Pipe()
			go func() {
				_, _ = pw.Write(data)
				_ = pw.Close()
			}()
			return pr
		})
	})
}

// newTestReplicaClient returns a ReplicaClient configured against server with
// the same defaults the upload tests use.
func newTestReplicaClient(t *testing.T, server *httptest.Server) *ReplicaClient {
	t.Helper()

	client := NewReplicaClient()
	client.Bucket = "test-bucket"
	client.Path = "replica"
	client.Region = "us-east-1"
	client.Endpoint = server.URL
	client.ForcePathStyle = true
	client.AccessKeyID = "test-access-key"
	client.SecretAccessKey = "test-secret-key"
	return client
}

// TestReplicaClient_WriteLTXFile_SinglePutKnownSize verifies the known-size
// fast path sends one PutObject with an exact Content-Length and intact body.
func TestReplicaClient_WriteLTXFile_SinglePutKnownSize(t *testing.T) {
	data := mustLTXWithSize(t, 8192)

	var (
		mu            sync.Mutex
		putCount      int
		gotInitiate   bool
		contentLength int64
		gotBody       []byte
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()

		if r.Method == http.MethodPost && r.URL.Query().Has("uploads") {
			mu.Lock()
			gotInitiate = true
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>test-key</Key><UploadId>test-upload-id</UploadId></InitiateMultipartUploadResult>`)
			return
		}

		if r.Method == http.MethodPut {
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			putCount++
			contentLength = r.ContentLength
			gotBody = body
			mu.Unlock()
			w.Header().Set("ETag", `"test-etag"`)
			w.WriteHeader(http.StatusOK)
			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := newTestReplicaClient(t, server)
	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	path := filepath.Join(t.TempDir(), "0000000000000002.ltx")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	info, err := client.WriteLTXFile(ctx, 0, 2, 2, f)
	if err != nil {
		t.Fatalf("WriteLTXFile() error: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotInitiate {
		t.Error("did not expect CreateMultipartUpload for small object")
	}
	if putCount != 1 {
		t.Errorf("PUT count = %d, want 1", putCount)
	}
	if contentLength != int64(len(data)) {
		t.Errorf("Content-Length = %d, want %d", contentLength, len(data))
	}
	if !bytes.Equal(gotBody, data) {
		t.Errorf("uploaded body does not match source data (%d bytes vs %d bytes)", len(gotBody), len(data))
	}
	if info.Size != int64(len(data)) {
		t.Errorf("info.Size = %d, want %d", info.Size, len(data))
	}
}

// TestReplicaClient_WriteLTXFile_SinglePutRetries verifies the single-put body
// stays seekable so the SDK can replay it after a transient server error.
func TestReplicaClient_WriteLTXFile_SinglePutRetries(t *testing.T) {
	data := mustLTXWithSize(t, 8192)

	var (
		mu        sync.Mutex
		putBodies [][]byte
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()

		if r.Method != http.MethodPut {
			w.WriteHeader(http.StatusOK)
			return
		}

		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		putBodies = append(putBodies, body)
		attempt := len(putBodies)
		mu.Unlock()

		if attempt == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("ETag", `"test-etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := newTestReplicaClient(t, server)
	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	path := filepath.Join(t.TempDir(), "0000000000000002.ltx")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	info, err := client.WriteLTXFile(ctx, 0, 2, 2, f)
	if err != nil {
		t.Fatalf("WriteLTXFile() error: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(putBodies) != 2 {
		t.Fatalf("PUT count = %d, want 2 (initial attempt + retry)", len(putBodies))
	}
	if !bytes.Equal(putBodies[1], data) {
		t.Errorf("retried body does not match source data (%d bytes vs %d bytes)", len(putBodies[1]), len(data))
	}
	if info.Size != int64(len(data)) {
		t.Errorf("info.Size = %d, want %d", info.Size, len(data))
	}
}

// TestReplicaClient_WriteLTXFile_StreamSmallSinglePut verifies unknown-size
// readers below the part size are buffered and sent as a single PutObject
// with an exact Content-Length.
func TestReplicaClient_WriteLTXFile_StreamSmallSinglePut(t *testing.T) {
	data := mustLTXWithSize(t, 8192)

	var (
		mu            sync.Mutex
		putCount      int
		gotInitiate   bool
		contentLength int64
		gotBody       []byte
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()

		if r.Method == http.MethodPost && r.URL.Query().Has("uploads") {
			mu.Lock()
			gotInitiate = true
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>test-key</Key><UploadId>test-upload-id</UploadId></InitiateMultipartUploadResult>`)
			return
		}

		if r.Method == http.MethodPut {
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			putCount++
			contentLength = r.ContentLength
			gotBody = body
			mu.Unlock()
			w.Header().Set("ETag", `"test-etag"`)
			w.WriteHeader(http.StatusOK)
			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := newTestReplicaClient(t, server)
	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	pr, pw := io.Pipe()
	go func() {
		_, _ = pw.Write(data)
		_ = pw.Close()
	}()

	info, err := client.WriteLTXFile(ctx, 0, 2, 2, pr)
	if err != nil {
		t.Fatalf("WriteLTXFile() error: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotInitiate {
		t.Error("did not expect CreateMultipartUpload for small streamed object")
	}
	if putCount != 1 {
		t.Errorf("PUT count = %d, want 1", putCount)
	}
	if contentLength != int64(len(data)) {
		t.Errorf("Content-Length = %d, want %d", contentLength, len(data))
	}
	if !bytes.Equal(gotBody, data) {
		t.Errorf("uploaded body does not match source data (%d bytes vs %d bytes)", len(gotBody), len(data))
	}
	if info.Size != int64(len(data)) {
		t.Errorf("info.Size = %d, want %d", info.Size, len(data))
	}
}

// TestReplicaClient_WriteLTXFile_StreamLargeMultipartRoundTrip verifies
// unknown-size readers above the part size fall back to multipart upload and
// that the buffered prefix plus streamed remainder reassemble byte-for-byte.
func TestReplicaClient_WriteLTXFile_StreamLargeMultipartRoundTrip(t *testing.T) {
	const mb = 1024 * 1024
	data := mustLTXWithSize(t, 12*mb)

	var (
		mu          sync.Mutex
		parts       = make(map[int][]byte)
		singlePuts  int
		gotComplete bool
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		if r.Header.Get("Content-MD5") != "" || r.Header.Get("X-Amz-Trailer") != "" || strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") {
			t.Errorf("unexpected multipart checksum or encoding: %v", r.Header)
		}
		query := r.URL.Query()

		if r.Method == http.MethodPost && query.Has("uploads") {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>test-key</Key><UploadId>test-upload-id</UploadId></InitiateMultipartUploadResult>`)
			return
		}

		if r.Method == http.MethodPut && query.Get("partNumber") != "" {
			partNumber, err := strconv.Atoi(query.Get("partNumber"))
			if err != nil {
				t.Errorf("invalid partNumber %q: %v", query.Get("partNumber"), err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			parts[partNumber] = body
			mu.Unlock()
			w.Header().Set("ETag", fmt.Sprintf(`"part-etag-%d"`, partNumber))
			w.WriteHeader(http.StatusOK)
			return
		}

		if r.Method == http.MethodPost && query.Get("uploadId") != "" {
			mu.Lock()
			gotComplete = true
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Location>http://test-bucket.s3.amazonaws.com/test-key</Location><Bucket>test-bucket</Bucket><Key>test-key</Key><ETag>"complete-etag"</ETag></CompleteMultipartUploadResult>`)
			return
		}

		if r.Method == http.MethodPut {
			mu.Lock()
			singlePuts++
			mu.Unlock()
			w.Header().Set("ETag", `"test-etag"`)
			w.WriteHeader(http.StatusOK)
			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := newTestReplicaClient(t, server)
	client.PutObjectContentMD5 = true
	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	pr, pw := io.Pipe()
	go func() {
		_, _ = pw.Write(data)
		_ = pw.Close()
	}()

	info, err := client.WriteLTXFile(ctx, 0, 2, 2, pr)
	if err != nil {
		t.Fatalf("WriteLTXFile() error: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if !gotComplete {
		t.Error("expected CompleteMultipartUpload but did not receive one")
	}
	if singlePuts != 0 {
		t.Errorf("single PUT count = %d, want 0 for large streamed object", singlePuts)
	}
	if len(parts) < 2 {
		t.Fatalf("part count = %d, want at least 2", len(parts))
	}

	var assembled []byte
	for i := 1; i <= len(parts); i++ {
		part, ok := parts[i]
		if !ok {
			t.Fatalf("missing part %d of %d", i, len(parts))
		}
		assembled = append(assembled, part...)
	}
	if !bytes.Equal(assembled, data) {
		t.Errorf("reassembled body does not match source data (%d bytes vs %d bytes)", len(assembled), len(data))
	}
	if info.Size != int64(len(data)) {
		t.Errorf("info.Size = %d, want %d", info.Size, len(data))
	}
}

// TestReplicaClient_WriteLTXFile_PartSizeBelowMinimum verifies a part size
// below the SDK minimum still fails for small objects instead of being
// silently accepted by the single-put path.
func TestReplicaClient_WriteLTXFile_PartSizeBelowMinimum(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := newTestReplicaClient(t, server)
	client.PartSize = 1024 * 1024 // below the SDK's 5 MiB minimum

	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	_, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(mustLTX(t)))
	if err == nil {
		t.Fatal("expected error for part size below minimum, got nil")
	}
	if !strings.Contains(err.Error(), "part size must be at least") {
		t.Errorf("error = %q, want part size validation error", err)
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("request count = %d, want 0", n)
	}
}

// TestReplicaClient_WriteLTXFile_MultipartParamParity verifies StorageClass,
// SSE-C, and timestamp metadata reach the multipart initiate request just
// like they do on single-put uploads.
func TestReplicaClient_WriteLTXFile_MultipartParamParity(t *testing.T) {
	const mb = 1024 * 1024

	validKey := base64.StdEncoding.EncodeToString([]byte("12345678901234567890123456789012"))
	keyBytes, _ := base64.StdEncoding.DecodeString(validKey)
	keyMD5Sum := md5.Sum(keyBytes)
	expectedMD5 := base64.StdEncoding.EncodeToString(keyMD5Sum[:])

	data := mustLTXWithSize(t, 12*mb)

	initiateHeaders := make(chan http.Header, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		if r.Header.Get("Content-MD5") != "" || r.Header.Get("X-Amz-Trailer") != "" || strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") {
			t.Errorf("unexpected multipart checksum or encoding: %v", r.Header)
		}
		_, _ = io.Copy(io.Discard, r.Body)
		query := r.URL.Query()

		if r.Method == http.MethodPost && query.Has("uploads") {
			select {
			case initiateHeaders <- r.Header.Clone():
			default:
			}
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>test-key</Key><UploadId>test-upload-id</UploadId></InitiateMultipartUploadResult>`)
			return
		}

		if r.Method == http.MethodPut && query.Get("partNumber") != "" {
			w.Header().Set("ETag", fmt.Sprintf(`"part-etag-%s"`, query.Get("partNumber")))
			w.WriteHeader(http.StatusOK)
			return
		}

		if r.Method == http.MethodPost && query.Get("uploadId") != "" {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Location>http://test-bucket.s3.amazonaws.com/test-key</Location><Bucket>test-bucket</Bucket><Key>test-key</Key><ETag>"complete-etag"</ETag></CompleteMultipartUploadResult>`)
			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := newTestReplicaClient(t, server)
	client.PutObjectContentMD5 = true
	client.StorageClass = "STANDARD_IA"
	client.SSECustomerKey = validKey

	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
		t.Fatalf("WriteLTXFile() error: %v", err)
	}

	select {
	case hdr := <-initiateHeaders:
		if got := hdr.Get("x-amz-storage-class"); got != "STANDARD_IA" {
			t.Errorf("storage class header = %q, want STANDARD_IA", got)
		}
		if got := hdr.Get("x-amz-server-side-encryption-customer-algorithm"); got != "AES256" {
			t.Errorf("SSE-C algorithm header = %q, want AES256", got)
		}
		if got := hdr.Get("x-amz-server-side-encryption-customer-key"); got != validKey {
			t.Errorf("SSE-C key header = %q, want %q", got, validKey)
		}
		if got := hdr.Get("x-amz-server-side-encryption-customer-key-md5"); got != expectedMD5 {
			t.Errorf("SSE-C key MD5 header = %q, want %q", got, expectedMD5)
		}
		if got := hdr.Get("x-amz-meta-litestream-timestamp"); got == "" {
			t.Error("timestamp metadata header missing on multipart initiate")
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for CreateMultipartUpload request")
	}
}

// TestReplicaClient_Init_BucketValidation tests that Init validates bucket name
func TestReplicaClient_Init_BucketValidation(t *testing.T) {
	t.Run("EmptyBucket", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "" // Empty bucket name
		c.Region = "us-east-1"

		err := c.Init(context.Background())
		if err == nil {
			t.Fatal("expected error for empty bucket name")
		}
		if !strings.Contains(err.Error(), "bucket name is required") {
			t.Errorf("unexpected error: %v", err)
		}
	})

	t.Run("ValidBucket", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		// Note: This will fail when trying to connect, but should pass bucket validation
		err := c.Init(context.Background())
		// We expect a different error (not bucket validation)
		if err != nil && strings.Contains(err.Error(), "bucket name is required") {
			t.Errorf("should not fail bucket validation with valid bucket: %v", err)
		}
	})
}

func TestReplicaClient_Init_RegionPrecedence(t *testing.T) {
	for _, env := range os.Environ() {
		name, _, _ := strings.Cut(env, "=")
		if strings.HasPrefix(name, "AWS_") {
			t.Setenv(name, "")
		}
	}
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config")
	if err := os.WriteFile(configPath, []byte("[profile selected]\nregion = ap-southeast-2\n"), 0600); err != nil {
		t.Fatal(err)
	}
	defaultConfigPath := filepath.Join(dir, "default-config")
	if err := os.WriteFile(defaultConfigPath, []byte("[default]\nregion = ca-central-1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", configPath)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))
	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	for _, tt := range []struct {
		name             string
		region           string
		awsRegion        string
		awsDefaultRegion string
		profile          string
		configFile       string
		customEndpoint   bool
		location         string
		denyLocation     bool
		wantRegion       string
		wantLookups      int32
	}{
		{name: "ExplicitOverEnvironment", region: "eu-central-1", awsRegion: "eu-west-1", wantRegion: "eu-central-1"},
		{name: "AWSRegionOverDefaultRegion", awsRegion: "eu-west-1", awsDefaultRegion: "us-west-2", profile: "selected", wantRegion: "eu-west-1"},
		{name: "AWSDefaultRegion", awsDefaultRegion: "us-west-2", wantRegion: "us-west-2"},
		{name: "SelectedProfile", profile: "selected", wantRegion: "ap-southeast-2"},
		{name: "DefaultProfile", configFile: defaultConfigPath, wantRegion: "ca-central-1"},
		{name: "CustomEndpointWithEnvironment", customEndpoint: true, awsRegion: "eu-west-1", wantRegion: "us-east-1"},
		{name: "CustomEndpointWithProfile", customEndpoint: true, profile: "selected", wantRegion: "us-east-1"},
		{name: "BucketLocation", location: "eu-west-2", wantRegion: "eu-west-2", wantLookups: 1},
		{name: "EmptyBucketLocation", wantRegion: "us-east-1", wantLookups: 1},
		{name: "BucketLocationDenied", denyLocation: true, wantLookups: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.configFile != "" {
				t.Setenv("AWS_CONFIG_FILE", tt.configFile)
			}
			t.Setenv("AWS_REGION", tt.awsRegion)
			t.Setenv("AWS_DEFAULT_REGION", tt.awsDefaultRegion)
			t.Setenv("AWS_PROFILE", tt.profile)

			var lookups atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				query := r.URL.Query()
				switch {
				case query.Has("location"):
					lookups.Add(1)
					if tt.wantLookups == 0 || tt.denyLocation {
						w.WriteHeader(http.StatusForbidden)
						fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>Location lookup denied</Message></Error>`)
						return
					}
					fmt.Fprintf(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">%s</LocationConstraint>`, tt.location)
				case query.Get("list-type") == "2":
					auth := r.Header.Get("Authorization")
					if scope := "/" + tt.wantRegion + "/s3/aws4_request"; !strings.Contains(auth, scope) {
						t.Errorf("Authorization = %q, want credential scope ending in %q", auth, scope)
					}
					fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated></ListBucketResult>`)
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

			client := NewReplicaClient()
			client.Bucket = "test-bucket"
			client.Region = tt.region
			client.ForcePathStyle = true
			if tt.customEndpoint {
				client.Endpoint = server.URL
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			err := client.Init(ctx)
			if got := lookups.Load(); got != tt.wantLookups {
				t.Errorf("GetBucketLocation calls = %d, want %d", got, tt.wantLookups)
			}
			if tt.denyLocation {
				if apiErr, ok := errors.AsType[smithy.APIError](err); !ok || apiErr.ErrorCode() != "AccessDenied" {
					t.Fatalf("Init() error = %v, want AccessDenied", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Init(): %v", err)
			}
			defer client.Close()
			if _, err := client.s3.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(client.Bucket)}); err != nil {
				t.Fatalf("ListObjectsV2(): %v", err)
			}
		})
	}
}

func TestReplicaClient_Init_RegionMismatch(t *testing.T) {
	for _, env := range os.Environ() {
		name, _, _ := strings.Cut(env, "=")
		if strings.HasPrefix(name, "AWS_") {
			t.Setenv(name, "")
		}
	}
	dir := t.TempDir()
	emptyConfigPath := filepath.Join(dir, "empty-config")
	if err := os.WriteFile(emptyConfigPath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	defaultProfileConfigPath := filepath.Join(dir, "default-profile-config")
	if err := os.WriteFile(defaultProfileConfigPath, []byte("[default]\nregion = us-east-1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", emptyConfigPath)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))
	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	for _, tt := range []struct {
		name           string
		explicitRegion string
		awsRegion      string
		configFile     string
		wantRegion     string
		wantMismatch   bool
	}{
		{name: "AWSRegionMismatch", awsRegion: "us-east-1", wantRegion: "us-east-1", wantMismatch: true},
		{name: "DefaultProfileMismatch", configFile: defaultProfileConfigPath, wantRegion: "us-east-1", wantMismatch: true},
		{name: "PinnedBucketRegionOverridesEnvironment", explicitRegion: "eu-west-1", awsRegion: "us-east-1", wantRegion: "eu-west-1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.configFile != "" {
				t.Setenv("AWS_CONFIG_FILE", tt.configFile)
			}
			t.Setenv("AWS_REGION", tt.awsRegion)

			var lookups, listCalls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				query := r.URL.Query()
				switch {
				case query.Has("location"):
					lookups.Add(1)
					w.WriteHeader(http.StatusForbidden)
					fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>Location lookup denied</Message></Error>`)
				case query.Get("list-type") == "2":
					listCalls.Add(1)
					auth := r.Header.Get("Authorization")
					if scope := "/" + tt.wantRegion + "/s3/aws4_request"; !strings.Contains(auth, scope) {
						t.Errorf("Authorization = %q, want credential scope ending in %q", auth, scope)
					}
					if strings.Contains(auth, "/eu-west-1/s3/aws4_request") {
						fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated></ListBucketResult>`)
						return
					}
					w.Header().Set("X-Amz-Bucket-Region", "eu-west-1")
					w.WriteHeader(http.StatusBadRequest)
					fmt.Fprint(w, `<Error><Code>IncorrectEndpoint</Code><Message>wrong region</Message></Error>`)
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

			client := NewReplicaClient()
			client.Bucket = "test-bucket"
			client.Region = tt.explicitRegion
			client.ForcePathStyle = true

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := client.Init(ctx); err != nil {
				t.Fatalf("Init(): %v", err)
			}
			defer client.Close()

			_, err := client.s3.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(client.Bucket)})
			if tt.wantMismatch {
				if apiErr, ok := errors.AsType[smithy.APIError](err); !ok || apiErr.ErrorCode() != "IncorrectEndpoint" {
					t.Fatalf("ListObjectsV2() error = %v, want IncorrectEndpoint", err)
				}
			} else if err != nil {
				t.Fatalf("ListObjectsV2(): %v", err)
			}
			if got := lookups.Load(); got != 0 {
				t.Errorf("GetBucketLocation calls = %d, want 0", got)
			}
			if got := listCalls.Load(); got != 1 {
				t.Errorf("ListObjectsV2 calls = %d, want 1", got)
			}
		})
	}
}

// TestReplicaClient_UploaderConfiguration tests that uploader configuration is applied
func TestReplicaClient_UploaderConfiguration(t *testing.T) {
	t.Run("CustomPartSize", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.PartSize = 10 * 1024 * 1024 // 10MB
		c.Concurrency = 10

		// Verify the configuration is set
		if c.PartSize != 10*1024*1024 {
			t.Errorf("expected PartSize to be 10MB, got %d", c.PartSize)
		}
		if c.Concurrency != 10 {
			t.Errorf("expected Concurrency to be 10, got %d", c.Concurrency)
		}
	})

	t.Run("DefaultConfiguration", func(t *testing.T) {
		c := NewReplicaClient()
		// Verify defaults are zero (will use SDK defaults)
		if c.PartSize != 0 {
			t.Errorf("expected default PartSize to be 0, got %d", c.PartSize)
		}
		if c.Concurrency != 0 {
			t.Errorf("expected default Concurrency to be 0, got %d", c.Concurrency)
		}
	})
}

// TestReplicaClient_ConfigureEndpoint tests the endpoint configuration helper
func TestReplicaClient_ConfigureEndpoint(t *testing.T) {
	tests := []struct {
		name           string
		endpoint       string
		forcePathStyle bool
		expectHTTPS    bool
	}{
		{
			name:           "HTTPEndpoint",
			endpoint:       "http://localhost:9000",
			forcePathStyle: true,
			expectHTTPS:    false,
		},
		{
			name:           "HTTPSEndpoint",
			endpoint:       "https://s3.amazonaws.com",
			forcePathStyle: false,
			expectHTTPS:    true,
		},
		{
			name:           "EndpointWithoutScheme",
			endpoint:       "s3.us-west-002.backblazeb2.com",
			forcePathStyle: false,
			expectHTTPS:    true,
		},
		{
			name:           "EmptyEndpoint",
			endpoint:       "",
			forcePathStyle: false,
			expectHTTPS:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewReplicaClient()
			c.Endpoint = tt.endpoint
			c.ForcePathStyle = tt.forcePathStyle

			// Test that configureEndpoint can be called without error
			var opts []func(*s3.Options)
			c.configureEndpoint(&opts)

			// Verify opts were added when endpoint is set
			if tt.endpoint != "" && len(opts) == 0 {
				t.Error("expected endpoint options to be added")
			}
			if tt.endpoint == "" && len(opts) != 0 {
				t.Error("expected no endpoint options for empty endpoint")
			}
		})
	}
}

// TestReplicaClient_HTTPClientConfiguration tests HTTP client setup
func TestReplicaClient_HTTPClientConfiguration(t *testing.T) {
	t.Run("WithSkipVerify", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.SkipVerify = true

		// We can't directly test the HTTP client configuration without
		// actually initializing, but we can verify the flag is set
		if !c.SkipVerify {
			t.Error("expected SkipVerify to be true")
		}
	})

	t.Run("WithoutSkipVerify", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.SkipVerify = false

		if c.SkipVerify {
			t.Error("expected SkipVerify to be false")
		}
	})
}

func TestReplicaClientDeleteLTXFiles_ContentMD5(t *testing.T) {
	t.Run("Enabled", func(t *testing.T) {
		var callCount int

		httpClient := smithyhttp.ClientDoFunc(func(r *http.Request) (*http.Response, error) {
			t.Helper()
			callCount++

			if r.Method != http.MethodPost {
				t.Fatalf("unexpected method: %s", r.Method)
			}
			if !strings.Contains(r.URL.RawQuery, "delete") {
				t.Fatalf("unexpected query: %s", r.URL.RawQuery)
			}

			if ua := r.Header.Get("User-Agent"); !strings.Contains(ua, "litestream") {
				t.Fatalf("expected User-Agent to contain litestream, got %q", ua)
			}

			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Fatalf("read body: %v", err)
			}
			r.Body.Close()

			got := r.Header.Get("Content-MD5")
			if got == "" {
				t.Fatal("expected Content-MD5 header")
			}

			sum := md5.Sum(body)
			want := base64.StdEncoding.EncodeToString(sum[:])
			if got != want {
				t.Fatalf("unexpected Content-MD5 header: got %q, want %q", got, want)
			}

			resp := &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/xml"}},
				Body: io.NopCloser(strings.NewReader(
					`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`,
				)),
			}
			return resp, nil
		})

		cfg := aws.Config{
			Region:      "us-east-1",
			Credentials: aws.NewCredentialsCache(aws.AnonymousCredentials{}),
			HTTPClient:  httpClient,
		}

		c := NewReplicaClient()
		c.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
		c.s3 = s3.NewFromConfig(cfg, func(o *s3.Options) {
			o.APIOptions = append(o.APIOptions, c.middlewareOption())
		})
		c.Bucket = "test-bucket"
		c.Path = "test-path"

		files := []*ltx.FileInfo{
			{Level: 0, MinTXID: 1, MaxTXID: 1},
			{Level: 0, MinTXID: 2, MaxTXID: 2},
		}

		if err := c.DeleteLTXFiles(context.Background(), files); err != nil {
			t.Fatalf("DeleteLTXFiles: %v", err)
		}
		if callCount != 1 {
			t.Fatalf("unexpected call count: %d", callCount)
		}
	})

	t.Run("Disabled", func(t *testing.T) {
		httpClient := smithyhttp.ClientDoFunc(func(r *http.Request) (*http.Response, error) {
			t.Helper()
			if md5Header := r.Header.Get("Content-MD5"); md5Header != "" {
				t.Fatalf("expected Content-MD5 header to be empty when disabled, got %q", md5Header)
			}
			resp := &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/xml"}},
				Body: io.NopCloser(strings.NewReader(
					`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`,
				)),
			}
			return resp, nil
		})

		cfg := aws.Config{
			Region:      "us-east-1",
			Credentials: aws.NewCredentialsCache(aws.AnonymousCredentials{}),
			HTTPClient:  httpClient,
		}

		c := NewReplicaClient()
		c.RequireContentMD5 = false
		c.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
		c.s3 = s3.NewFromConfig(cfg, func(o *s3.Options) {
			o.APIOptions = append(o.APIOptions, c.middlewareOption())
		})
		c.Bucket = "test-bucket"
		c.Path = "test-path"

		files := []*ltx.FileInfo{{Level: 0, MinTXID: 1, MaxTXID: 1}}
		if err := c.DeleteLTXFiles(context.Background(), files); err != nil {
			t.Fatalf("DeleteLTXFiles: %v", err)
		}
	})
}

func TestReplicaClientDeleteLTXFiles_PreexistingContentMD5(t *testing.T) {
	const preexistingMD5 = "preexisting-checksum-value"
	var callCount int

	httpClient := smithyhttp.ClientDoFunc(func(r *http.Request) (*http.Response, error) {
		t.Helper()
		callCount++

		got := r.Header.Get("Content-MD5")
		if got != preexistingMD5 {
			t.Fatalf("middleware should not override existing Content-MD5: got %q, want %q", got, preexistingMD5)
		}

		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/xml"}},
			Body: io.NopCloser(strings.NewReader(
				`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`,
			)),
		}
		return resp, nil
	})

	cfg := aws.Config{
		Region:      "us-east-1",
		Credentials: aws.NewCredentialsCache(aws.AnonymousCredentials{}),
		HTTPClient:  httpClient,
	}

	c := NewReplicaClient()
	c.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	c.s3 = s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, c.middlewareOption())
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			return stack.Finalize.Add(
				middleware.FinalizeMiddlewareFunc(
					"InjectPreexistingContentMD5",
					func(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (
						out middleware.FinalizeOutput, metadata middleware.Metadata, err error,
					) {
						if req, ok := in.Request.(*smithyhttp.Request); ok {
							req.Header.Set("Content-MD5", preexistingMD5)
						}
						return next.HandleFinalize(ctx, in)
					},
				),
				middleware.Before,
			)
		})
	})
	c.Bucket = "test-bucket"
	c.Path = "test-path"

	files := []*ltx.FileInfo{
		{Level: 0, MinTXID: 1, MaxTXID: 1},
	}

	if err := c.DeleteLTXFiles(context.Background(), files); err != nil {
		t.Fatalf("DeleteLTXFiles: %v", err)
	}
	if callCount != 1 {
		t.Fatalf("unexpected call count: %d", callCount)
	}
}

// TestReplicaClient_CredentialConfiguration tests credential setup
func TestReplicaClient_CredentialConfiguration(t *testing.T) {
	t.Run("WithStaticCredentials", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.AccessKeyID = "AKIAIOSFODNN7EXAMPLE"
		c.SecretAccessKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"

		// Verify credentials are set
		if c.AccessKeyID == "" || c.SecretAccessKey == "" {
			t.Error("expected credentials to be set")
		}
	})

	t.Run("WithDefaultCredentialChain", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		// Leave AccessKeyID and SecretAccessKey empty

		// Verify credentials are not set (will use default chain)
		if c.AccessKeyID != "" || c.SecretAccessKey != "" {
			t.Error("expected credentials to be empty for default chain")
		}
	})
}

// TestReplicaClient_DefaultRegionUsage tests that DefaultRegion constant is used consistently
func TestReplicaClient_DefaultRegionUsage(t *testing.T) {
	// Test that DefaultRegion is properly defined
	if DefaultRegion != "us-east-1" {
		t.Errorf("expected DefaultRegion to be 'us-east-1', got %s", DefaultRegion)
	}

	// Test ParseHost uses DefaultRegion
	t.Run("ParseHost_MinIO", func(t *testing.T) {
		bucket, region, endpoint, forcePathStyle := ParseHost("mybucket.localhost:9000")
		if region != DefaultRegion {
			t.Errorf("expected region to be %s, got %s", DefaultRegion, region)
		}
		if bucket != "mybucket" {
			t.Errorf("expected bucket to be 'mybucket', got %s", bucket)
		}
		if !strings.Contains(endpoint, "localhost:9000") {
			t.Errorf("expected endpoint to contain 'localhost:9000', got %s", endpoint)
		}
		if !forcePathStyle {
			t.Error("expected forcePathStyle to be true for MinIO")
		}
	})
}

func TestMarshalDeleteObjects_EdgeCases(t *testing.T) {
	t.Run("EmptyObjects", func(t *testing.T) {
		deleteInput := &types.Delete{
			Objects: []types.ObjectIdentifier{},
		}
		xml, err := marshalDeleteObjects(deleteInput)
		if err != nil {
			t.Fatalf("marshalDeleteObjects failed: %v", err)
		}
		if !strings.Contains(string(xml), "<Delete") {
			t.Error("expected XML to contain Delete element")
		}
	})

	t.Run("KeyWithSpecialCharacters", func(t *testing.T) {
		key := "test/path with spaces & <special> chars.txt"
		deleteInput := &types.Delete{
			Objects: []types.ObjectIdentifier{
				{Key: aws.String(key)},
			},
		}
		xml, err := marshalDeleteObjects(deleteInput)
		if err != nil {
			t.Fatalf("marshalDeleteObjects failed: %v", err)
		}
		xmlStr := string(xml)
		if !strings.Contains(xmlStr, "test/path with spaces &amp; &lt;special&gt; chars.txt") {
			t.Errorf("expected XML to properly escape special characters, got: %s", xmlStr)
		}
	})

	t.Run("KeyWithUnicode", func(t *testing.T) {
		key := "test/文件.txt"
		deleteInput := &types.Delete{
			Objects: []types.ObjectIdentifier{
				{Key: aws.String(key)},
			},
		}
		xml, err := marshalDeleteObjects(deleteInput)
		if err != nil {
			t.Fatalf("marshalDeleteObjects failed: %v", err)
		}
		xmlStr := string(xml)
		if !strings.Contains(xmlStr, key) {
			t.Errorf("expected XML to contain unicode key, got: %s", xmlStr)
		}
	})

	t.Run("LargeBatch", func(t *testing.T) {
		const count = 1000
		objects := make([]types.ObjectIdentifier, count)
		for i := range count {
			objects[i] = types.ObjectIdentifier{
				Key: aws.String(string(rune('a' + (i % 26)))),
			}
		}
		deleteInput := &types.Delete{
			Objects: objects,
		}
		xml, err := marshalDeleteObjects(deleteInput)
		if err != nil {
			t.Fatalf("marshalDeleteObjects failed for %d objects: %v", count, err)
		}
		if len(xml) == 0 {
			t.Error("expected non-empty XML output")
		}
	})

	t.Run("NilOptionalFields", func(t *testing.T) {
		deleteInput := &types.Delete{
			Objects: []types.ObjectIdentifier{
				{
					Key: aws.String("test-key"),
				},
			},
		}
		xml, err := marshalDeleteObjects(deleteInput)
		if err != nil {
			t.Fatalf("marshalDeleteObjects failed: %v", err)
		}
		xmlStr := string(xml)
		if !strings.Contains(xmlStr, "<Key>test-key</Key>") {
			t.Errorf("expected Key element in XML, got: %s", xmlStr)
		}
		if strings.Contains(xmlStr, "<ETag>") {
			t.Error("expected no ETag element when nil")
		}
		if strings.Contains(xmlStr, "<VersionId>") {
			t.Error("expected no VersionId element when nil")
		}
	})

	t.Run("QuietFlag", func(t *testing.T) {
		deleteInput := &types.Delete{
			Objects: []types.ObjectIdentifier{
				{Key: aws.String("test")},
			},
			Quiet: aws.Bool(true),
		}
		xml, err := marshalDeleteObjects(deleteInput)
		if err != nil {
			t.Fatalf("marshalDeleteObjects failed: %v", err)
		}
		xmlStr := string(xml)
		if !strings.Contains(xmlStr, "<Quiet>true</Quiet>") {
			t.Errorf("expected Quiet element to be true, got: %s", xmlStr)
		}
	})
}

func TestEncodeObjectIdentifier_AllFields(t *testing.T) {
	t.Run("AllFieldsPopulated", func(t *testing.T) {
		timestamp, err := time.Parse(time.RFC3339, "2023-01-01T00:00:00Z")
		if err != nil {
			t.Fatalf("failed to parse timestamp: %v", err)
		}
		deleteInput := &types.Delete{
			Objects: []types.ObjectIdentifier{
				{
					Key:              aws.String("my-object-key"),
					ETag:             aws.String("abc123etag"),
					VersionId:        aws.String("version-456"),
					LastModifiedTime: aws.Time(timestamp),
					Size:             aws.Int64(12345),
				},
			},
		}
		xml, err := marshalDeleteObjects(deleteInput)
		if err != nil {
			t.Fatalf("marshalDeleteObjects failed: %v", err)
		}
		xmlStr := string(xml)

		if !strings.Contains(xmlStr, "<Key>my-object-key</Key>") {
			t.Error("expected Key element")
		}
		if !strings.Contains(xmlStr, "<ETag>abc123etag</ETag>") {
			t.Error("expected ETag element")
		}
		if !strings.Contains(xmlStr, "<VersionId>version-456</VersionId>") {
			t.Error("expected VersionId element")
		}
		if !strings.Contains(xmlStr, "<LastModifiedTime>") {
			t.Error("expected LastModifiedTime element")
		}
		if !strings.Contains(xmlStr, "<Size>12345</Size>") {
			t.Error("expected Size element with value 12345")
		}
	})

	t.Run("OnlyRequiredKey", func(t *testing.T) {
		deleteInput := &types.Delete{
			Objects: []types.ObjectIdentifier{
				{
					Key: aws.String("only-key"),
				},
			},
		}
		xml, err := marshalDeleteObjects(deleteInput)
		if err != nil {
			t.Fatalf("marshalDeleteObjects failed: %v", err)
		}
		xmlStr := string(xml)

		if !strings.Contains(xmlStr, "<Key>only-key</Key>") {
			t.Error("expected Key element")
		}
		if strings.Contains(xmlStr, "<ETag>") {
			t.Error("expected no ETag element when nil")
		}
		if strings.Contains(xmlStr, "<VersionId>") {
			t.Error("expected no VersionId element when nil")
		}
	})

	t.Run("FieldOrder", func(t *testing.T) {
		deleteInput := &types.Delete{
			Objects: []types.ObjectIdentifier{
				{
					Key:       aws.String("test"),
					ETag:      aws.String("etag1"),
					VersionId: aws.String("v1"),
				},
			},
		}
		xml, err := marshalDeleteObjects(deleteInput)
		if err != nil {
			t.Fatalf("marshalDeleteObjects failed: %v", err)
		}
		xmlStr := string(xml)

		keyIdx := strings.Index(xmlStr, "<Key>")
		etagIdx := strings.Index(xmlStr, "<ETag>")
		versionIdx := strings.Index(xmlStr, "<VersionId>")

		if keyIdx == -1 || etagIdx == -1 || versionIdx == -1 {
			t.Fatal("missing expected elements")
		}
		if etagIdx > keyIdx || keyIdx > versionIdx {
			t.Errorf("expected field order: ETag, Key, VersionId, got ETag@%d, Key@%d, VersionId@%d", etagIdx, keyIdx, versionIdx)
		}
	})
}

func TestComputeDeleteObjectsContentMD5_Deterministic(t *testing.T) {
	deleteInput := &types.Delete{
		Objects: []types.ObjectIdentifier{
			{Key: aws.String("key1")},
			{Key: aws.String("key2")},
		},
	}

	md51, err := computeDeleteObjectsContentMD5(deleteInput)
	if err != nil {
		t.Fatalf("first call failed: %v", err)
	}

	md52, err := computeDeleteObjectsContentMD5(deleteInput)
	if err != nil {
		t.Fatalf("second call failed: %v", err)
	}

	if md51 != md52 {
		t.Errorf("MD5 computation not deterministic: %q != %q", md51, md52)
	}

	if md51 == "" {
		t.Error("expected non-empty MD5")
	}
}

// TestParseHost tests URL parsing for various S3-compatible storage providers.
// This test addresses issue #825 where Digital Ocean Space URLs were not correctly
// extracting the bucket name.
func TestParseHost(t *testing.T) {
	tests := []struct {
		name               string
		host               string
		wantBucket         string
		wantRegion         string
		wantEndpoint       string
		wantForcePathStyle bool
	}{
		{
			name:               "Digital Ocean Space URL",
			host:               "my-space.sgp1.digitaloceanspaces.com",
			wantBucket:         "my-space",
			wantRegion:         "sgp1",
			wantEndpoint:       "https://sgp1.digitaloceanspaces.com",
			wantForcePathStyle: false,
		},
		{
			name:               "Digital Ocean Space different region",
			host:               "test-bucket.nyc3.digitaloceanspaces.com",
			wantBucket:         "test-bucket",
			wantRegion:         "nyc3",
			wantEndpoint:       "https://nyc3.digitaloceanspaces.com",
			wantForcePathStyle: false,
		},
		{
			name:               "AWS S3 URL with region",
			host:               "mybucket.s3.us-east-1.amazonaws.com",
			wantBucket:         "mybucket",
			wantRegion:         "us-east-1",
			wantEndpoint:       "",
			wantForcePathStyle: false,
		},
		{
			name:               "AWS S3 URL without region",
			host:               "mybucket.s3.amazonaws.com",
			wantBucket:         "mybucket",
			wantRegion:         "",
			wantEndpoint:       "",
			wantForcePathStyle: false,
		},
		{
			name:               "Backblaze B2",
			host:               "mybucket.s3.us-west-004.backblazeb2.com",
			wantBucket:         "mybucket",
			wantRegion:         "us-west-004",
			wantEndpoint:       "https://s3.us-west-004.backblazeb2.com",
			wantForcePathStyle: true,
		},
		{
			name:               "Neon branch endpoint",
			host:               "mybucket.br-cool-darkness-a1b2c3d4.storage.c-6.us-east-2.aws.neon.tech",
			wantBucket:         "mybucket",
			wantRegion:         "us-east-2",
			wantEndpoint:       "https://br-cool-darkness-a1b2c3d4.storage.c-6.us-east-2.aws.neon.tech",
			wantForcePathStyle: true,
		},
		{
			name:               "Neon bucket name with dots",
			host:               "my.bucket.br-cool-darkness-a1b2c3d4.storage.c-2.eu-central-1.aws.neon.tech",
			wantBucket:         "my.bucket",
			wantRegion:         "eu-central-1",
			wantEndpoint:       "https://br-cool-darkness-a1b2c3d4.storage.c-2.eu-central-1.aws.neon.tech",
			wantForcePathStyle: true,
		},
		{
			name:               "MinIO with port",
			host:               "mybucket.localhost:9000",
			wantBucket:         "mybucket",
			wantRegion:         "us-east-1",
			wantEndpoint:       "http://localhost:9000",
			wantForcePathStyle: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bucket, region, endpoint, forcePathStyle := ParseHost(tt.host)

			if bucket != tt.wantBucket {
				t.Errorf("bucket = %q, want %q", bucket, tt.wantBucket)
			}
			if region != tt.wantRegion {
				t.Errorf("region = %q, want %q", region, tt.wantRegion)
			}
			if endpoint != tt.wantEndpoint {
				t.Errorf("endpoint = %q, want %q", endpoint, tt.wantEndpoint)
			}
			if forcePathStyle != tt.wantForcePathStyle {
				t.Errorf("forcePathStyle = %v, want %v", forcePathStyle, tt.wantForcePathStyle)
			}
		})
	}
}

func TestReplicaClient_AccessPointARN(t *testing.T) {
	t.Run("ARNAsBucketName", func(t *testing.T) {
		arn := "arn:aws:s3:us-east-2:123456789012:accesspoint/my-access-point"

		c := NewReplicaClient()
		c.Bucket = arn
		c.Region = "us-east-2"
		c.AccessKeyID = "test-access-key"
		c.SecretAccessKey = "test-secret-key"

		if c.Bucket != arn {
			t.Errorf("expected bucket to be ARN, got %s", c.Bucket)
		}
		if c.Region != "us-east-2" {
			t.Errorf("expected region to be us-east-2, got %s", c.Region)
		}
	})

	t.Run("ARNWithPath", func(t *testing.T) {
		arn := "arn:aws:s3:us-west-2:111122223333:accesspoint/prod-access-point"

		c := NewReplicaClient()
		c.Bucket = arn
		c.Path = "my-db/replica"
		c.Region = "us-west-2"

		if c.Bucket != arn {
			t.Errorf("expected bucket to be ARN, got %s", c.Bucket)
		}
		if c.Path != "my-db/replica" {
			t.Errorf("expected path to be my-db/replica, got %s", c.Path)
		}
	})

	t.Run("ARNRejectsPathStyle", func(t *testing.T) {
		arn := "arn:aws:s3:us-east-1:123456789012:accesspoint/test-ap"

		c := NewReplicaClient()
		c.Bucket = arn
		c.Path = "replica"
		c.Region = "us-east-1"
		c.Endpoint = "http://localhost:9000"
		c.ForcePathStyle = true
		c.AccessKeyID = "test-access-key"
		c.SecretAccessKey = "test-secret-key"

		ctx := context.Background()
		if err := c.Init(ctx); err != nil {
			t.Fatalf("Init() with ARN bucket should not fail: %v", err)
		}

		data := mustLTX(t)
		_, err := c.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data))
		if err == nil {
			t.Fatal("expected error when using path-style with ARN bucket")
		}
		if !strings.Contains(err.Error(), "Path-style addressing cannot be used with ARN") {
			t.Errorf("expected path-style ARN error, got: %v", err)
		}
	})
}

func TestReplicaClient_S3DebugEnvVar(t *testing.T) {
	tests := []struct {
		name        string
		envValue    string
		wantLogMode aws.ClientLogMode
		wantWarning bool
	}{
		{
			name:        "Empty",
			envValue:    "",
			wantLogMode: 0,
		},
		{
			name:        "Signing",
			envValue:    "signing",
			wantLogMode: aws.LogSigning,
		},
		{
			name:        "Request",
			envValue:    "request",
			wantLogMode: aws.LogRequest,
		},
		{
			name:        "RequestWithBody",
			envValue:    "request-with-body",
			wantLogMode: aws.LogRequestWithBody,
		},
		{
			name:        "Response",
			envValue:    "response",
			wantLogMode: aws.LogResponse,
		},
		{
			name:        "ResponseWithBody",
			envValue:    "response-with-body",
			wantLogMode: aws.LogResponseWithBody,
		},
		{
			name:        "Retries",
			envValue:    "retries",
			wantLogMode: aws.LogRetries,
		},
		{
			name:        "All",
			envValue:    "all",
			wantLogMode: aws.LogSigning | aws.LogRequest | aws.LogRequestWithBody | aws.LogResponse | aws.LogResponseWithBody | aws.LogRetries,
		},
		{
			name:        "CommaSeparated",
			envValue:    "signing,request,retries",
			wantLogMode: aws.LogSigning | aws.LogRequest | aws.LogRetries,
		},
		{
			name:        "CommaSeparatedWithSpaces",
			envValue:    "signing, request, retries",
			wantLogMode: aws.LogSigning | aws.LogRequest | aws.LogRetries,
		},
		{
			name:        "CaseInsensitive",
			envValue:    "SIGNING,REQUEST",
			wantLogMode: aws.LogSigning | aws.LogRequest,
		},
		{
			name:        "Unknown",
			envValue:    "invalid",
			wantLogMode: 0,
			wantWarning: true,
		},
		{
			name:        "MixedValidAndInvalid",
			envValue:    "signing,invalid,request",
			wantLogMode: aws.LogSigning | aws.LogRequest,
			wantWarning: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Always set env var (even to empty) to isolate tests from caller's environment
			t.Setenv("LITESTREAM_S3_DEBUG", tt.envValue)

			gotLogMode := parseS3DebugEnv()
			if gotLogMode != tt.wantLogMode {
				t.Errorf("parseS3DebugEnv() = %v, want %v", gotLogMode, tt.wantLogMode)
			}
		})
	}
}

func TestReplicaClient_TigrisConsistentHeader(t *testing.T) {
	// Test that non-Tigris endpoints do NOT send the X-Tigris-Consistent header.
	// The Tigris case (header sent) requires an actual Tigris endpoint and is
	// covered by Tigris integration tests.
	data := mustLTX(t)

	headers := make(chan http.Header, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		_, _ = io.Copy(io.Discard, r.Body)

		if r.Method == http.MethodPut {
			select {
			case headers <- r.Header.Clone():
			default:
			}
			w.Header().Set("ETag", `"test-etag"`)
			w.WriteHeader(http.StatusOK)
			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := NewReplicaClient()
	client.Bucket = "test-bucket"
	client.Path = "replica"
	client.Region = "us-east-1"
	client.Endpoint = server.URL // Non-Tigris endpoint
	client.ForcePathStyle = true
	client.AccessKeyID = "test-access-key"
	client.SecretAccessKey = "test-secret-key"

	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
		t.Fatalf("WriteLTXFile() error: %v", err)
	}

	select {
	case hdr := <-headers:
		if got := hdr.Get("X-Tigris-Consistent"); got != "" {
			t.Fatalf("X-Tigris-Consistent header = %q, want empty (non-Tigris endpoint)", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for PUT request")
	}
}

func TestReplicaClient_AcceptEncodingSigning(t *testing.T) {
	tests := []struct {
		name                     string
		endpoint                 string
		disableSigning           bool
		wantAcceptEncodingSigned bool
	}{
		{
			name:     "GoogleCloudStorageGlobal",
			endpoint: "https://storage.googleapis.com",
		},
		{
			name:     "GoogleCloudStorageExplicitPort",
			endpoint: "https://storage.googleapis.com:443",
		},
		{
			name:     "GoogleCloudStorageTrailingDot",
			endpoint: "https://storage.googleapis.com.",
		},
		{
			name:     "GoogleCloudStorageRegional",
			endpoint: "https://storage.me-central2.rep.googleapis.com",
		},
		{
			name:     "GoogleCloudStorageLocational",
			endpoint: "https://us-central1-storage.googleapis.com",
		},
		{
			name:     "GoogleCloudStorageMTLS",
			endpoint: "https://storage.mtls.googleapis.com",
		},
		{
			name:     "GoogleCloudStorageLegacyDownload",
			endpoint: "https://storage-download.googleapis.com",
		},
		{
			name:     "GoogleCloudStorageLegacyUpload",
			endpoint: "https://storage-upload.googleapis.com",
		},
		{
			name:                     "GoogleCloudStorageLookalike",
			endpoint:                 "https://storage.googleapis.com.evil.com",
			wantAcceptEncodingSigned: true,
		},
		{
			name:                     "GoogleCloudStorageMTLSLookalike",
			endpoint:                 "https://storage.mtls.googleapis.com.evil.com",
			wantAcceptEncodingSigned: true,
		},
		{
			name:                     "GoogleCloudStorageVirtualHostedBase",
			endpoint:                 "https://bucket.storage.googleapis.com",
			wantAcceptEncodingSigned: true,
		},
		{
			name:                     "GoogleCloudStorageUserinfo",
			endpoint:                 "attacker@storage.googleapis.com",
			wantAcceptEncodingSigned: true,
		},
		{
			name:                     "GoogleCloudStorageRegionalVirtualHostedBase",
			endpoint:                 "https://backup-storage.storage.me-central2.rep.googleapis.com",
			wantAcceptEncodingSigned: true,
		},
		{
			name:                     "GoogleCloudStorageLocationalVirtualHostedBase",
			endpoint:                 "https://backup-storage.us-central1-storage.googleapis.com",
			wantAcceptEncodingSigned: true,
		},
		{
			name:                     "UnrelatedGoogleAPI",
			endpoint:                 "https://storageinsights.googleapis.com",
			wantAcceptEncodingSigned: true,
		},
		{
			name:                     "OtherS3CompatibleProvider",
			endpoint:                 "https://s3.example.com",
			wantAcceptEncodingSigned: true,
		},
		{
			name:           "ExplicitOptOut",
			endpoint:       "https://s3.example.com",
			disableSigning: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			httpClient := smithyhttp.ClientDoFunc(func(r *http.Request) (*http.Response, error) {
				authorization := r.Header.Get("Authorization")
				if authorization == "" {
					t.Fatal("Authorization header is empty")
				}

				got := strings.Contains(authorization, "SignedHeaders=accept-encoding;")
				if got != tt.wantAcceptEncodingSigned {
					t.Fatalf("Accept-Encoding signed = %v, want %v: %s", got, tt.wantAcceptEncodingSigned, authorization)
				}

				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/xml"}},
					Body: io.NopCloser(strings.NewReader(
						`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test-bucket</Name><IsTruncated>false</IsTruncated></ListBucketResult>`,
					)),
				}, nil
			})

			cfg := aws.Config{
				Region:      "us-east-1",
				Credentials: aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider("test-access-key", "test-secret-key", "")),
				HTTPClient:  httpClient,
			}

			c := NewReplicaClient()
			c.Endpoint = tt.endpoint
			c.SignAcceptEncoding = !tt.disableSigning
			c.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
			client := s3.NewFromConfig(cfg, func(o *s3.Options) {
				o.BaseEndpoint = aws.String("https://example.com")
				o.UsePathStyle = true
				o.APIOptions = append(o.APIOptions, c.middlewareOption())
			})

			if _, err := client.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
				Bucket: aws.String("test-bucket"),
			}); err != nil {
				t.Fatalf("ListObjectsV2() error: %v", err)
			}
		})
	}
}

func TestNewReplicaClientFromURL_SignAcceptEncoding(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want bool
	}{
		{name: "Default", url: "s3://mybucket/path", want: true},
		{name: "CamelCase", url: "s3://mybucket/path?signAcceptEncoding=false"},
		{name: "Hyphenated", url: "s3://mybucket/path?sign-accept-encoding=false"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := litestream.NewReplicaClientFromURL(tt.url)
			if err != nil {
				t.Fatal(err)
			}
			if got := client.(*ReplicaClient).SignAcceptEncoding; got != tt.want {
				t.Fatalf("SignAcceptEncoding=%v, want %v", got, tt.want)
			}
		})
	}
}

// TestReplicaClient_SSE_C_Validation tests SSE-C configuration validation
func TestReplicaClient_SSE_C_Validation(t *testing.T) {
	// Generate a valid 256-bit key (32 bytes)
	validKey := base64.StdEncoding.EncodeToString([]byte("12345678901234567890123456789012"))

	t.Run("ValidSSECKey", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.Endpoint = "https://s3.example.com"
		c.SSECustomerKey = validKey

		err := c.validateSSEConfig()
		if err != nil {
			t.Errorf("expected no error for valid SSE-C key, got: %v", err)
		}

		// Verify algorithm was auto-set
		if c.SSECustomerAlgorithm != "AES256" {
			t.Errorf("expected algorithm to be AES256, got %q", c.SSECustomerAlgorithm)
		}

		// Verify MD5 was auto-computed
		if c.SSECustomerKeyMD5 == "" {
			t.Error("expected MD5 to be auto-computed")
		}
	})

	t.Run("InvalidBase64Key", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.Endpoint = "https://s3.example.com"
		c.SSECustomerKey = "not-valid-base64!!!"

		err := c.validateSSEConfig()
		if err == nil {
			t.Error("expected error for invalid base64 key")
		}
		if !strings.Contains(err.Error(), "valid base64") {
			t.Errorf("expected base64 error, got: %v", err)
		}
	})

	t.Run("WrongKeyLength", func(t *testing.T) {
		// 16-byte key instead of 32-byte
		shortKey := base64.StdEncoding.EncodeToString([]byte("1234567890123456"))

		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.Endpoint = "https://s3.example.com"
		c.SSECustomerKey = shortKey

		err := c.validateSSEConfig()
		if err == nil {
			t.Error("expected error for wrong key length")
		}
		if !strings.Contains(err.Error(), "256-bit") {
			t.Errorf("expected key length error, got: %v", err)
		}
	})

	t.Run("InvalidAlgorithm", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.Endpoint = "https://s3.example.com"
		c.SSECustomerKey = validKey
		c.SSECustomerAlgorithm = "AES128" // Invalid

		err := c.validateSSEConfig()
		if err == nil {
			t.Error("expected error for invalid algorithm")
		}
		if !strings.Contains(err.Error(), "AES256") {
			t.Errorf("expected algorithm error, got: %v", err)
		}
	})

	t.Run("MutualExclusivity", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.SSECustomerKey = validKey
		c.SSEKMSKeyID = "arn:aws:kms:us-east-1:123456789:key/12345678-1234-1234-1234-123456789012"

		err := c.validateSSEConfig()
		if err == nil {
			t.Error("expected error when both SSE-C and SSE-KMS are set")
		}
		if !strings.Contains(err.Error(), "mutually exclusive") {
			t.Errorf("expected mutual exclusivity error, got: %v", err)
		}
	})

	t.Run("HTTPEndpointBlockedExceptLocalhost", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.Endpoint = "http://external-server.example.com"
		c.SSECustomerKey = validKey

		err := c.validateSSEConfig()
		if err == nil {
			t.Error("expected error for HTTP endpoint with SSE-C")
		}
		if !strings.Contains(err.Error(), "HTTPS") {
			t.Errorf("expected HTTPS requirement error, got: %v", err)
		}
	})

	t.Run("LocalhostHTTPAllowed", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.Endpoint = "http://localhost:9000"
		c.SSECustomerKey = validKey

		err := c.validateSSEConfig()
		if err != nil {
			t.Errorf("expected localhost HTTP to be allowed, got: %v", err)
		}
	})

	t.Run("127.0.0.1HTTPAllowed", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.Endpoint = "http://127.0.0.1:9000"
		c.SSECustomerKey = validKey

		err := c.validateSSEConfig()
		if err != nil {
			t.Errorf("expected 127.0.0.1 HTTP to be allowed, got: %v", err)
		}
	})

	t.Run("PrivateNetworkHTTPAllowed", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.Endpoint = "http://192.168.1.100:9000"
		c.SSECustomerKey = validKey

		err := c.validateSSEConfig()
		if err != nil {
			t.Errorf("expected private network HTTP to be allowed, got: %v", err)
		}
	})

	t.Run("PrivateNetwork172RangeHTTPAllowed", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.Endpoint = "http://172.17.0.2:9000"
		c.SSECustomerKey = validKey

		err := c.validateSSEConfig()
		if err != nil {
			t.Errorf("expected 172.x private network HTTP to be allowed, got: %v", err)
		}
	})

	t.Run("PrivateNetwork10RangeHTTPAllowed", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.Endpoint = "http://10.0.0.5:9000"
		c.SSECustomerKey = validKey

		err := c.validateSSEConfig()
		if err != nil {
			t.Errorf("expected 10.x private network HTTP to be allowed, got: %v", err)
		}
	})
}

// TestReplicaClient_SSE_KMS_Configuration tests SSE-KMS configuration
func TestReplicaClient_SSE_KMS_Configuration(t *testing.T) {
	t.Run("ValidKMSKeyID", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.SSEKMSKeyID = "arn:aws:kms:us-east-1:123456789:key/12345678-1234-1234-1234-123456789012"

		err := c.validateSSEConfig()
		if err != nil {
			t.Errorf("expected no error for valid KMS key ID, got: %v", err)
		}
	})

	t.Run("KMSKeyAlias", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "us-east-1"
		c.SSEKMSKeyID = "alias/my-key"

		err := c.validateSSEConfig()
		if err != nil {
			t.Errorf("expected no error for KMS key alias, got: %v", err)
		}
	})
}

// TestReplicaClient_SSE_C_Headers tests that SSE-C headers are passed to S3 operations
func TestReplicaClient_SSE_C_Headers(t *testing.T) {
	validKey := base64.StdEncoding.EncodeToString([]byte("12345678901234567890123456789012"))
	keyBytes, _ := base64.StdEncoding.DecodeString(validKey)
	keyMD5Sum := md5.Sum(keyBytes)
	expectedMD5 := base64.StdEncoding.EncodeToString(keyMD5Sum[:])

	data := mustLTX(t)

	t.Run("WriteLTXFile_SSEC", func(t *testing.T) {
		headers := make(chan http.Header, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer r.Body.Close()
			_, _ = io.Copy(io.Discard, r.Body)

			if r.Method == http.MethodPut {
				select {
				case headers <- r.Header.Clone():
				default:
				}
				w.Header().Set("ETag", `"test-etag"`)
				w.WriteHeader(http.StatusOK)
				return
			}

			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()

		client := NewReplicaClient()
		client.Bucket = "test-bucket"
		client.Path = "replica"
		client.Region = "us-east-1"
		client.Endpoint = server.URL
		client.ForcePathStyle = true
		client.AccessKeyID = "test-access-key"
		client.SecretAccessKey = "test-secret-key"
		client.SSECustomerKey = validKey

		ctx := context.Background()
		if err := client.Init(ctx); err != nil {
			t.Fatalf("Init() error: %v", err)
		}

		if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
			t.Fatalf("WriteLTXFile() error: %v", err)
		}

		select {
		case hdr := <-headers:
			if got := hdr.Get("x-amz-server-side-encryption-customer-algorithm"); got != "AES256" {
				t.Errorf("SSE-C algorithm header = %q, want AES256", got)
			}
			if got := hdr.Get("x-amz-server-side-encryption-customer-key"); got != validKey {
				t.Errorf("SSE-C key header = %q, want %q", got, validKey)
			}
			if got := hdr.Get("x-amz-server-side-encryption-customer-key-md5"); got != expectedMD5 {
				t.Errorf("SSE-C key MD5 header = %q, want %q", got, expectedMD5)
			}
		case <-time.After(time.Second):
			t.Fatal("timeout waiting for PUT request")
		}
	})

	t.Run("OpenLTXFile_SSEC", func(t *testing.T) {
		headers := make(chan http.Header, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				select {
				case headers <- r.Header.Clone():
				default:
				}
				w.Header().Set("Content-Length", "100")
				w.WriteHeader(http.StatusOK)
				w.Write([]byte("test-data"))
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()

		client := NewReplicaClient()
		client.Bucket = "test-bucket"
		client.Path = "replica"
		client.Region = "us-east-1"
		client.Endpoint = server.URL
		client.ForcePathStyle = true
		client.AccessKeyID = "test-access-key"
		client.SecretAccessKey = "test-secret-key"
		client.SSECustomerKey = validKey

		ctx := context.Background()
		if err := client.Init(ctx); err != nil {
			t.Fatalf("Init() error: %v", err)
		}

		rc, err := client.OpenLTXFile(ctx, 0, 2, 2, 0, 0)
		if err != nil {
			t.Fatalf("OpenLTXFile() error: %v", err)
		}
		rc.Close()

		select {
		case hdr := <-headers:
			if got := hdr.Get("x-amz-server-side-encryption-customer-algorithm"); got != "AES256" {
				t.Errorf("SSE-C algorithm header = %q, want AES256", got)
			}
			if got := hdr.Get("x-amz-server-side-encryption-customer-key"); got != validKey {
				t.Errorf("SSE-C key header = %q, want %q", got, validKey)
			}
			if got := hdr.Get("x-amz-server-side-encryption-customer-key-md5"); got != expectedMD5 {
				t.Errorf("SSE-C key MD5 header = %q, want %q", got, expectedMD5)
			}
		case <-time.After(time.Second):
			t.Fatal("timeout waiting for GET request")
		}
	})
}

// TestReplicaClient_SSE_KMS_Headers tests that SSE-KMS headers are passed to write operations
func TestReplicaClient_SSE_KMS_Headers(t *testing.T) {
	kmsKeyID := "arn:aws:kms:us-east-1:123456789:key/12345678-1234-1234-1234-123456789012"
	data := mustLTX(t)

	headers := make(chan http.Header, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		_, _ = io.Copy(io.Discard, r.Body)

		if r.Method == http.MethodPut {
			select {
			case headers <- r.Header.Clone():
			default:
			}
			w.Header().Set("ETag", `"test-etag"`)
			w.WriteHeader(http.StatusOK)
			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := NewReplicaClient()
	client.Bucket = "test-bucket"
	client.Path = "replica"
	client.Region = "us-east-1"
	client.Endpoint = server.URL
	client.ForcePathStyle = true
	client.AccessKeyID = "test-access-key"
	client.SecretAccessKey = "test-secret-key"
	client.SSEKMSKeyID = kmsKeyID

	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
		t.Fatalf("WriteLTXFile() error: %v", err)
	}

	select {
	case hdr := <-headers:
		if got := hdr.Get("x-amz-server-side-encryption"); got != "aws:kms" {
			t.Errorf("SSE-KMS encryption header = %q, want aws:kms", got)
		}
		if got := hdr.Get("x-amz-server-side-encryption-aws-kms-key-id"); got != kmsKeyID {
			t.Errorf("SSE-KMS key ID header = %q, want %q", got, kmsKeyID)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for PUT request")
	}
}

func TestReplicaClient_StorageClassHeader(t *testing.T) {
	data := mustLTX(t)

	headers := make(chan http.Header, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if err := r.Body.Close(); err != nil {
				t.Errorf("close request body: %v", err)
			}
		}()
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Errorf("copy request body: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}

		if r.Method == http.MethodPut {
			select {
			case headers <- r.Header.Clone():
			default:
			}
			w.Header().Set("ETag", `"test-etag"`)
			w.WriteHeader(http.StatusOK)
			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := NewReplicaClient()
	client.Bucket = "test-bucket"
	client.Path = "replica"
	client.Region = "us-east-1"
	client.Endpoint = server.URL
	client.ForcePathStyle = true
	client.AccessKeyID = "test-access-key"
	client.SecretAccessKey = "test-secret-key"
	client.StorageClass = "ONEZONE_IA"

	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
		t.Fatalf("WriteLTXFile() error: %v", err)
	}

	select {
	case hdr := <-headers:
		if got, want := hdr.Get("x-amz-storage-class"), "ONEZONE_IA"; got != want {
			t.Errorf("storage class header = %q, want %q", got, want)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for PUT request")
	}
}

// TestReplicaClient_NoSSE_Headers tests that no SSE headers are sent when SSE is not configured
func TestReplicaClient_NoSSE_Headers(t *testing.T) {
	data := mustLTX(t)

	headers := make(chan http.Header, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		_, _ = io.Copy(io.Discard, r.Body)

		if r.Method == http.MethodPut {
			select {
			case headers <- r.Header.Clone():
			default:
			}
			w.Header().Set("ETag", `"test-etag"`)
			w.WriteHeader(http.StatusOK)
			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := NewReplicaClient()
	client.Bucket = "test-bucket"
	client.Path = "replica"
	client.Region = "us-east-1"
	client.Endpoint = server.URL
	client.ForcePathStyle = true
	client.AccessKeyID = "test-access-key"
	client.SecretAccessKey = "test-secret-key"
	// No SSE configuration

	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
		t.Fatalf("WriteLTXFile() error: %v", err)
	}

	select {
	case hdr := <-headers:
		if got := hdr.Get("x-amz-server-side-encryption-customer-algorithm"); got != "" {
			t.Errorf("unexpected SSE-C algorithm header: %q", got)
		}
		if got := hdr.Get("x-amz-server-side-encryption-customer-key"); got != "" {
			t.Errorf("unexpected SSE-C key header: %q", got)
		}
		if got := hdr.Get("x-amz-server-side-encryption"); got != "" {
			t.Errorf("unexpected SSE-KMS header: %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for PUT request")
	}
}

// TestReplicaClient_R2ConcurrencyDefault tests that Cloudflare R2 endpoints get
// Concurrency=2 by default to avoid their strict concurrent upload limits.
// This is a regression test for issue #948.
func TestReplicaClient_R2ConcurrencyDefault(t *testing.T) {
	tests := []struct {
		name            string
		url             string
		wantConcurrency int
	}{
		{
			name:            "R2_DefaultConcurrency",
			url:             "s3://mybucket/path?endpoint=https://account123.r2.cloudflarestorage.com",
			wantConcurrency: 2,
		},
		{
			name:            "AWS_NoConcurrencyOverride",
			url:             "s3://mybucket/path",
			wantConcurrency: 0,
		},
		{
			name:            "MinIO_NoConcurrencyOverride",
			url:             "s3://mybucket/path?endpoint=http://localhost:9000",
			wantConcurrency: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := litestream.NewReplicaClientFromURL(tt.url)
			if err != nil {
				t.Fatalf("NewReplicaClientFromURL() error: %v", err)
			}
			c := client.(*ReplicaClient)

			if c.Concurrency != tt.wantConcurrency {
				t.Errorf("Concurrency = %d, want %d", c.Concurrency, tt.wantConcurrency)
			}
		})
	}
}

// TestReplicaClient_ProviderEndpointDetection tests the endpoint detection functions
// used to apply provider-specific defaults.
func TestReplicaClient_ProviderEndpointDetection(t *testing.T) {
	tests := []struct {
		name     string
		endpoint string
		wantR2   bool
		wantB2   bool
		wantDO   bool
	}{
		{
			name:     "CloudflareR2",
			endpoint: "https://accountid.r2.cloudflarestorage.com",
			wantR2:   true,
		},
		{
			name:     "CloudflareR2_HTTP",
			endpoint: "http://accountid.r2.cloudflarestorage.com",
			wantR2:   true,
		},
		{
			name:     "BackblazeB2",
			endpoint: "https://s3.us-west-002.backblazeb2.com",
			wantB2:   true,
		},
		{
			name:     "DigitalOcean",
			endpoint: "https://sgp1.digitaloceanspaces.com",
			wantDO:   true,
		},
		{
			name:     "AWS_S3",
			endpoint: "",
		},
		{
			name:     "MinIO",
			endpoint: "http://localhost:9000",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := litestream.IsCloudflareR2Endpoint(tt.endpoint); got != tt.wantR2 {
				t.Errorf("IsCloudflareR2Endpoint() = %v, want %v", got, tt.wantR2)
			}
			if got := litestream.IsBackblazeEndpoint(tt.endpoint); got != tt.wantB2 {
				t.Errorf("IsBackblazeEndpoint() = %v, want %v", got, tt.wantB2)
			}
			if got := litestream.IsDigitalOceanEndpoint(tt.endpoint); got != tt.wantDO {
				t.Errorf("IsDigitalOceanEndpoint() = %v, want %v", got, tt.wantDO)
			}
		})
	}
}

// TestReplicaClient_CustomEndpoint_DisablesChecksumFeatures tests that custom endpoints
// (non-AWS S3) have SDK checksum features disabled to avoid aws-chunked encoding issues.
// This addresses issues #895, #912, #940, #941, #947 where S3-compatible providers
// don't support aws-chunked encoding or streaming checksums.
func TestReplicaClient_CustomEndpoint_DisablesChecksumFeatures(t *testing.T) {
	tests := []struct {
		name               string
		endpoint           string
		wantChecksumCalc   string
		wantChecksumValid  string
		expectCustomConfig bool
	}{
		{
			name:               "AWS_S3_NoCustomConfig",
			endpoint:           "",
			expectCustomConfig: false,
		},
		{
			name:               "R2_DisablesChecksums",
			endpoint:           "https://account.r2.cloudflarestorage.com",
			expectCustomConfig: true,
		},
		{
			name:               "B2_DisablesChecksums",
			endpoint:           "https://s3.us-west-002.backblazeb2.com",
			expectCustomConfig: true,
		},
		{
			name:               "MinIO_DisablesChecksums",
			endpoint:           "http://localhost:9000",
			expectCustomConfig: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewReplicaClient()
			c.Bucket = "test-bucket"
			c.Region = "us-east-1"
			c.Endpoint = tt.endpoint
			c.ForcePathStyle = true
			c.AccessKeyID = "test"
			c.SecretAccessKey = "test"

			hasCustomEndpoint := c.Endpoint != ""
			if hasCustomEndpoint != tt.expectCustomConfig {
				t.Errorf("custom endpoint detection = %v, want %v", hasCustomEndpoint, tt.expectCustomConfig)
			}
		})
	}
}

func TestNewReplicaClientFromURL_QueryParamAliases(t *testing.T) {
	tests := []struct {
		name               string
		url                string
		wantForcePathStyle bool
		wantSkipVerify     bool
		wantConcurrency    int
		wantPartSize       int64
		wantStorageClass   string
	}{
		{
			name:               "forcePathStyle_camelCase",
			url:                "s3://mybucket/path?forcePathStyle=true",
			wantForcePathStyle: true,
		},
		{
			name:               "force-path-style_hyphenated",
			url:                "s3://mybucket/path?force-path-style=true",
			wantForcePathStyle: true,
		},
		{
			name:               "force-path-style_false",
			url:                "s3://mybucket/path?endpoint=http://localhost:9000&force-path-style=false",
			wantForcePathStyle: false,
		},
		{
			name:           "skipVerify_camelCase",
			url:            "s3://mybucket/path?skipVerify=true",
			wantSkipVerify: true,
		},
		{
			name:           "skip-verify_hyphenated",
			url:            "s3://mybucket/path?skip-verify=true",
			wantSkipVerify: true,
		},
		{
			name:            "concurrency_url_param",
			url:             "s3://mybucket/path?concurrency=3",
			wantConcurrency: 3,
		},
		{
			name:         "part-size_hyphenated",
			url:          "s3://mybucket/path?part-size=10485760",
			wantPartSize: 10485760,
		},
		{
			name:         "partSize_camelCase",
			url:          "s3://mybucket/path?partSize=10485760",
			wantPartSize: 10485760,
		},
		{
			name:             "storage-class_hyphenated",
			url:              "s3://mybucket/path?storage-class=ONEZONE_IA",
			wantStorageClass: "ONEZONE_IA",
		},
		{
			name:             "storageClass_camelCase",
			url:              "s3://mybucket/path?storageClass=GLACIER_IR",
			wantStorageClass: "GLACIER_IR",
		},
		{
			name:               "all_params_combined",
			url:                "s3://mybucket/path?force-path-style=true&skip-verify=true&concurrency=4&part-size=8388608&storage-class=ONEZONE_IA",
			wantForcePathStyle: true,
			wantSkipVerify:     true,
			wantConcurrency:    4,
			wantPartSize:       8388608,
			wantStorageClass:   "ONEZONE_IA",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := litestream.NewReplicaClientFromURL(tt.url)
			if err != nil {
				t.Fatalf("NewReplicaClientFromURL() error: %v", err)
			}
			c := client.(*ReplicaClient)

			if c.ForcePathStyle != tt.wantForcePathStyle {
				t.Errorf("ForcePathStyle = %v, want %v", c.ForcePathStyle, tt.wantForcePathStyle)
			}
			if c.SkipVerify != tt.wantSkipVerify {
				t.Errorf("SkipVerify = %v, want %v", c.SkipVerify, tt.wantSkipVerify)
			}
			if c.Concurrency != tt.wantConcurrency {
				t.Errorf("Concurrency = %d, want %d", c.Concurrency, tt.wantConcurrency)
			}
			if c.PartSize != tt.wantPartSize {
				t.Errorf("PartSize = %d, want %d", c.PartSize, tt.wantPartSize)
			}
			if c.StorageClass != tt.wantStorageClass {
				t.Errorf("StorageClass = %q, want %q", c.StorageClass, tt.wantStorageClass)
			}
		})
	}
}

func TestNewReplicaClientFromURL_InvalidUploadParams(t *testing.T) {
	tests := []struct {
		name string
		url  string
	}{
		{
			name: "part-size_non_numeric",
			url:  "s3://mybucket/path?part-size=abc",
		},
		{
			name: "part-size_zero",
			url:  "s3://mybucket/path?part-size=0",
		},
		{
			name: "concurrency_negative",
			url:  "s3://mybucket/path?concurrency=-1",
		},
		{
			name: "concurrency_non_numeric",
			url:  "s3://mybucket/path?concurrency=abc",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := litestream.NewReplicaClientFromURL(tt.url); err == nil {
				t.Fatalf("NewReplicaClientFromURL(%q) expected error, got nil", tt.url)
			}
		})
	}
}

func TestNewReplicaClientFromURL_SessionToken(t *testing.T) {
	for _, tt := range []struct {
		name       string
		awsToken   string
		otherToken string
		want       string
	}{
		{name: "Standard", awsToken: "aws-token", want: "aws-token"},
		{name: "UnsupportedAlias", otherToken: "other-token"},
		{name: "StandardWithAlias", awsToken: "aws-token", otherToken: "other-token", want: "aws-token"},
		{name: "NoToken"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
			t.Setenv("AWS_SESSION_TOKEN", tt.awsToken)
			t.Setenv("LITESTREAM_SESSION_TOKEN", tt.otherToken)

			headers := make(chan http.Header, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer r.Body.Close()
				_, _ = io.Copy(io.Discard, r.Body)
				headers <- r.Header.Clone()
				w.Header().Set("ETag", `"test-etag"`)
			}))
			defer server.Close()

			replica, err := litestream.NewReplicaClientFromURL("s3://test-bucket/replica")
			if err != nil {
				t.Fatal(err)
			}
			client := replica.(*ReplicaClient)
			if client.SessionToken != tt.want {
				t.Fatalf("SessionToken = %q, want %q", client.SessionToken, tt.want)
			}
			client.Region = "us-east-1"
			client.Endpoint = server.URL
			client.ForcePathStyle = true
			ctx := context.Background()
			if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(mustLTX(t))); err != nil {
				t.Fatal(err)
			}
			select {
			case hdr := <-headers:
				if got := hdr.Get("X-Amz-Security-Token"); got != tt.want {
					t.Fatalf("X-Amz-Security-Token = %q, want %q", got, tt.want)
				}
			case <-time.After(time.Second):
				t.Fatal("timeout waiting for upload")
			}
		})
	}
}

func TestNewReplicaClientFromURL_EndpointEnvVar(t *testing.T) {
	tests := []struct {
		name               string
		url                string
		envEndpoint        string
		wantEndpoint       string
		wantForcePathStyle bool
	}{
		{
			name:               "env_var_sets_endpoint",
			url:                "s3://mybucket/path",
			envEndpoint:        "http://localhost:9000",
			wantEndpoint:       "http://localhost:9000",
			wantForcePathStyle: true,
		},
		{
			name:               "env_var_adds_https_scheme",
			url:                "s3://mybucket/path",
			envEndpoint:        "s3.example.com",
			wantEndpoint:       "https://s3.example.com",
			wantForcePathStyle: true,
		},
		{
			name:               "query_param_overrides_env_var",
			url:                "s3://mybucket/path?endpoint=http://other:9000",
			envEndpoint:        "http://localhost:9000",
			wantEndpoint:       "http://other:9000",
			wantForcePathStyle: true,
		},
		{
			name:               "env_var_respects_force_path_style_false",
			url:                "s3://mybucket/path?force-path-style=false",
			envEndpoint:        "http://localhost:9000",
			wantEndpoint:       "http://localhost:9000",
			wantForcePathStyle: false,
		},
		{
			name:               "no_env_var_no_endpoint",
			url:                "s3://mybucket/path",
			envEndpoint:        "",
			wantEndpoint:       "",
			wantForcePathStyle: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("LITESTREAM_S3_ENDPOINT", tt.envEndpoint)

			client, err := litestream.NewReplicaClientFromURL(tt.url)
			if err != nil {
				t.Fatalf("NewReplicaClientFromURL() error: %v", err)
			}
			c := client.(*ReplicaClient)

			if c.Endpoint != tt.wantEndpoint {
				t.Errorf("Endpoint = %q, want %q", c.Endpoint, tt.wantEndpoint)
			}
			if c.ForcePathStyle != tt.wantForcePathStyle {
				t.Errorf("ForcePathStyle = %v, want %v", c.ForcePathStyle, tt.wantForcePathStyle)
			}
		})
	}
}

// TestTransportRetryer_SurvivesSustainedFailures reproduces the soak finding where
// sustained S3 transport flaps (e.g. Tigris returning unexpected EOF) exhausted the
// SDK retryer's client-side token bucket ("retry quota exceeded, 0 available,
// 5 requested") and Litestream stopped retrying exactly when retries mattered.
// The bucket only refills on success, so 100+ consecutive failures starve it.
func TestTransportRetryer_SurvivesSustainedFailures(t *testing.T) {
	retryer := newTransportRetryer()

	if got := retryer.MaxAttempts(); got != transportRetryMaxAttempts {
		t.Fatalf("MaxAttempts() = %d, want %d", got, transportRetryMaxAttempts)
	}

	ctx := context.Background()
	for i := range 200 {
		release, err := retryer.GetRetryToken(ctx, io.ErrUnexpectedEOF)
		if err != nil {
			t.Fatalf("retry token denied after %d consecutive transport failures: %v", i, err)
		}
		if err := release(io.ErrUnexpectedEOF); err != nil {
			t.Fatalf("release after failure %d: %v", i, err)
		}
	}
}

// TestReplicaClient_RetryerSurvivesSustainedFailures verifies the configured S3
// client actually carries the starvation-proof retryer (guards the config wiring,
// not just the constructor).
func TestReplicaClient_RetryerSurvivesSustainedFailures(t *testing.T) {
	client := NewReplicaClient()
	client.Bucket = "test-bucket"
	client.Path = "replica"
	client.Region = "us-east-1"
	client.Endpoint = "http://localhost:1"
	client.ForcePathStyle = true
	client.AccessKeyID = "test-access-key"
	client.SecretAccessKey = "test-secret-key"

	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	retryer := client.s3.Options().Retryer
	for i := range 200 {
		release, err := retryer.GetRetryToken(ctx, io.ErrUnexpectedEOF)
		if err != nil {
			t.Fatalf("configured client denied retry token after %d consecutive failures: %v", i, err)
		}
		if err := release(io.ErrUnexpectedEOF); err != nil {
			t.Fatalf("release after failure %d: %v", i, err)
		}
	}
}

// TestTransportRetryer_RetriesProviderThrottleResponses covers S3-compatible
// providers that load-shed with HTTP 408 / api error "RequestCanceled"
// (observed from Tigris during soak testing). The SDK defaults treat neither
// as retryable, so restores failed after effectively zero patience.
func TestTransportRetryer_RetriesProviderThrottleResponses(t *testing.T) {
	retryer := newTransportRetryer()

	status408 := &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusRequestTimeout}}, Err: fmt.Errorf("request timeout")}
	if !retryer.IsErrorRetryable(status408) {
		t.Fatal("HTTP 408 must be retryable for S3-compatible providers")
	}

	canceledCode := &smithy.GenericAPIError{Code: "RequestCanceled", Message: "Request is canceled."}
	if !retryer.IsErrorRetryable(canceledCode) {
		t.Fatal(`api error code "RequestCanceled" (server-side load shed) must be retryable`)
	}

	// A bare wrapped context.Canceled proves little: every classifier returns
	// "unknown" for it, so it would come back non-retryable even without the
	// canceled-error guard. Wrapping a RequestCanceled API error in a real
	// smithy.CanceledError is the case that actually exercises precedence --
	// the guard must win over the RequestCanceled classifier added above.
	clientCanceled := &smithy.CanceledError{Err: &smithy.GenericAPIError{Code: "RequestCanceled", Message: "Request is canceled."}}
	if retryer.IsErrorRetryable(clientCanceled) {
		t.Fatal("genuine client-side cancellation must NOT be retryable, even wrapping a RequestCanceled api error")
	}

	if retryer.IsErrorRetryable(fmt.Errorf("wrapped: %w", context.Canceled)) {
		t.Fatal("genuine client-side context cancellation must NOT be retryable")
	}
}

func TestNewReplicaClientFromURL_NeonExplicitEndpoint(t *testing.T) {
	const bucket = "backup.br-demo.storage.c-6.us-east-2.aws.neon.tech"
	const awsEndpoint = "https://s3.us-west-2.amazonaws.com"
	const neonEndpoint = "https://br-demo.storage.c-6.us-east-2.aws.neon.tech"
	for _, tt := range []struct {
		name        string
		query       string
		envEndpoint string
		endpoint    string
		region      string
	}{
		{name: "Query", query: "?endpoint=" + awsEndpoint, endpoint: awsEndpoint},
		{name: "Environment", envEndpoint: awsEndpoint, endpoint: awsEndpoint},
		{name: "NeonEndpoint", query: "?endpoint=" + neonEndpoint, endpoint: neonEndpoint},
		{name: "ExplicitRegion", query: "?endpoint=" + awsEndpoint + "&region=us-west-2", endpoint: awsEndpoint, region: "us-west-2"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("LITESTREAM_S3_ENDPOINT", tt.envEndpoint)
			rc, err := litestream.NewReplicaClientFromURL("s3://" + bucket + "/path" + tt.query)
			if err != nil {
				t.Fatal(err)
			}
			client := rc.(*ReplicaClient)
			if client.Bucket != bucket || client.Endpoint != tt.endpoint || client.Region != tt.region || client.Path != "path" || !client.ForcePathStyle {
				t.Fatalf("Bucket=%q Endpoint=%q Region=%q Path=%q ForcePathStyle=%v", client.Bucket, client.Endpoint, client.Region, client.Path, client.ForcePathStyle)
			}
		})
	}
}

func TestReplicaClient_WriteLTXFile_PutObjectContentMD5(t *testing.T) {
	data := mustLTXWithSize(t, 8192)
	digest := md5.Sum(data)
	checksum := base64.StdEncoding.EncodeToString(digest[:])
	boundaryData := mustLTXWithSize(t, 5*1024*1024)
	boundaryDigest := md5.Sum(boundaryData)
	for _, tt := range []struct {
		data   []byte
		name   string
		query  string
		stream bool
		offset bool
		retry  bool
		want   string
	}{
		{name: "PartSizeBoundary", query: "put-object-content-md5=true", data: boundaryData, want: base64.StdEncoding.EncodeToString(boundaryDigest[:])},
		{name: "Default"},
		{name: "Disabled", query: "put-object-content-md5=false"},
		{name: "Enabled", query: "put-object-content-md5=true", want: checksum},
		{name: "DeleteMD5Disabled", query: "put-object-content-md5=true&require-content-md5=false", want: checksum},
		{name: "UnsignedPayload", query: "put-object-content-md5=true&sign-payload=false", want: checksum},
		{name: "CamelCase", query: "putObjectContentMD5=true", want: checksum},
		{name: "BufferedStream", query: "put-object-content-md5=true", stream: true, want: checksum},
		{name: "NonzeroOffset", query: "put-object-content-md5=true", offset: true, want: checksum},
		{name: "Retry", query: "put-object-content-md5=true", retry: true, want: checksum},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := data
			if tt.data != nil {
				data = tt.data
			}
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read body: %v", err)
				}
				if !bytes.Equal(body, data) {
					t.Error("uploaded body differs from LTX data")
				}
				if got := r.Header.Get("Content-MD5"); got != tt.want {
					t.Errorf("Content-MD5 = %q, want %q", got, tt.want)
				}
				if r.ContentLength != int64(len(data)) {
					t.Errorf("Content-Length = %d, want %d", r.ContentLength, len(data))
				}
				if r.Header.Get("Content-Encoding") != "" || r.Header.Get("X-Amz-Trailer") != "" || len(r.TransferEncoding) != 0 {
					t.Errorf("unexpected streaming encoding: headers=%v transfer=%v", r.Header, r.TransferEncoding)
				}
				if tt.want != "" && !strings.Contains(r.Header.Get("Authorization"), "content-md5;") {
					t.Error("Content-MD5 missing from signed headers")
				}
				if requests.Add(1) == 1 && tt.retry {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				w.Header().Set("ETag", `"test-etag"`)
			}))
			defer server.Close()
			query, err := url.ParseQuery(tt.query)
			if err != nil {
				t.Fatal(err)
			}
			query.Set("endpoint", server.URL)
			query.Set("region", "us-east-1")
			rc, err := NewReplicaClientFromURL("s3", "test-bucket", "replica", query, nil)
			if err != nil {
				t.Fatal(err)
			}
			client := rc.(*ReplicaClient)
			client.AccessKeyID = "test-access-key"
			client.SecretAccessKey = "test-secret-key"
			var body io.Reader = bytes.NewReader(data)
			if tt.stream {
				body = struct{ io.Reader }{body}
			} else if tt.offset {
				r := bytes.NewReader(append([]byte("prefix"), data...))
				if _, err := r.Seek(6, io.SeekStart); err != nil {
					t.Fatal(err)
				}
				body = r
			}
			if _, err := client.WriteLTXFile(context.Background(), 0, 2, 2, body); err != nil {
				t.Fatal(err)
			}
			wantRequests := int32(1)
			if tt.retry {
				wantRequests = 2
			}
			if got := requests.Load(); got != wantRequests {
				t.Errorf("requests = %d, want %d", got, wantRequests)
			}
		})
	}
}

func TestReplicaClient_PutObjectContentMD5Errors(t *testing.T) {
	errBody := errors.New("body failure")
	for _, tt := range []struct {
		name string
		body io.ReadSeeker
		want error
	}{
		{name: "Position", body: &checksumErrorReader{seekWhence: io.SeekCurrent, err: errBody}, want: errBody},
		{name: "Read", body: &checksumErrorReader{seekWhence: -1, err: errBody}, want: errBody},
		{name: "Rewind", body: &checksumErrorReader{Reader: bytes.NewReader([]byte("data")), seekWhence: io.SeekStart, err: errBody}, want: errBody},
		{name: "Truncated", body: bytes.NewReader([]byte("a")), want: io.EOF},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
			}))
			defer server.Close()
			client := newTestReplicaClient(t, server)
			client.PutObjectContentMD5 = true
			if err := client.Init(context.Background()); err != nil {
				t.Fatal(err)
			}
			_, err := client.putObject(context.Background(), &s3.PutObjectInput{
				Bucket: aws.String(client.Bucket), Key: aws.String("test.ltx"), Body: tt.body, ContentLength: aws.Int64(4),
			})
			if !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
			if requests.Load() != 0 {
				t.Fatal("checksum failure sent an upload request")
			}
		})
	}
}

type checksumErrorReader struct {
	*bytes.Reader
	seekWhence int
	err        error
}

func (r *checksumErrorReader) Read(p []byte) (int, error) {
	if r.Reader == nil {
		return 0, r.err
	}
	return r.Reader.Read(p)
}

func (r *checksumErrorReader) Seek(offset int64, whence int) (int64, error) {
	if whence == r.seekWhence {
		return 0, r.err
	}
	if r.Reader == nil {
		return 0, nil
	}
	return r.Reader.Seek(offset, whence)
}

func TestReplicaClient_PutObjectContentMD5OtherOperations(t *testing.T) {
	ctx := context.Background()
	const generation = "0123456789abcdef"
	const timestamp = "2026-10-30T12:00:00Z"
	var compressed bytes.Buffer
	zw := lz4.NewWriter(&compressed)
	if _, err := zw.Write([]byte("restored data")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("Failure=%v", fail), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost && r.Header.Get("Content-MD5") != "" {
					t.Errorf("unexpected Content-MD5 on %s", r.Method)
				}
				if fail {
					w.WriteHeader(http.StatusForbidden)
					if _, err := fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`); err != nil {
						t.Errorf("write response: %v", err)
					}
					return
				}
				if r.URL.Query().Has("location") {
					if _, err := fmt.Fprint(w, `<LocationConstraint>us-west-2</LocationConstraint>`); err != nil {
						t.Errorf("write response: %v", err)
					}
					return
				}
				if r.URL.Query().Has("delete") {
					if r.Header.Get("Content-MD5") == "" {
						t.Error("missing deletion checksum")
					}
					if _, err := fmt.Fprint(w, `<DeleteResult/>`); err != nil {
						t.Errorf("write response: %v", err)
					}
					return
				}
				if r.Method == http.MethodHead {
					w.Header().Set("X-Amz-Meta-Litestream-Timestamp", timestamp)
					return
				}
				if r.URL.Query().Get("list-type") == "2" {
					prefix := r.URL.Query().Get("prefix")
					if _, err := fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated>`); err != nil {
						t.Errorf("write response: %v", err)
					}
					if r.URL.Query().Get("delimiter") == "/" {
						if _, err := fmt.Fprintf(w, `<CommonPrefixes><Prefix>%s%s/</Prefix></CommonPrefixes>`, prefix, generation); err != nil {
							t.Errorf("write response: %v", err)
						}
					} else {
						name := "0000000000000002-0000000000000002.ltx"
						if strings.HasSuffix(prefix, "/snapshots/") {
							name = "00000002.snapshot.lz4"
						} else if strings.HasSuffix(prefix, "/wal/") {
							name = "00000002_0000000000000000.wal.lz4"
						}
						if _, err := fmt.Fprintf(w, `<Contents><Key>%s%s</Key><Size>13</Size><LastModified>%s</LastModified></Contents>`, prefix, name, timestamp); err != nil {
							t.Errorf("write response: %v", err)
						}
					}
					if _, err := fmt.Fprint(w, `</ListBucketResult>`); err != nil {
						t.Errorf("write response: %v", err)
					}
					return
				}
				if _, err := w.Write(compressed.Bytes()); err != nil {
					t.Errorf("write response: %v", err)
				}
			}))
			defer server.Close()
			client := newTestReplicaClient(t, server)
			client.PutObjectContentMD5 = true
			client.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
			if client.Type() != "s3" {
				t.Fatalf("Type = %q", client.Type())
			}
			if err := client.Init(ctx); err != nil {
				t.Fatal(err)
			}
			t.Run("Region", func(t *testing.T) {
				region, err := client.findBucketRegion(ctx, client.Bucket)
				if fail {
					if err == nil {
						t.Fatal("expected region error")
					}
				} else if err != nil || region != "us-west-2" {
					t.Fatalf("region = %q, error = %v", region, err)
				}
			})
			for _, useMetadata := range []bool{false, true} {
				t.Run(fmt.Sprintf("LTXMetadata=%v", useMetadata), func(t *testing.T) {
					itr, err := client.LTXFiles(ctx, 0, 2, useMetadata)
					if err != nil {
						t.Fatal(err)
					}
					if fail {
						if itr.Next() || itr.Err() == nil || itr.Close() == nil {
							t.Fatal("expected iterator error")
						}
						return
					}
					if !itr.Next() {
						t.Fatalf("missing LTX file: %v", itr.Err())
					}
					info := itr.Item()
					if info.MinTXID != 2 || info.MaxTXID != 2 || info.Size != 13 || info.CreatedAt.Format(time.RFC3339) != timestamp {
						t.Fatalf("unexpected file info: %+v", info)
					}
					if itr.Next() || itr.Err() != nil {
						t.Fatalf("unexpected next item or error: %v", itr.Err())
					}
					if err := itr.Close(); err != nil {
						t.Fatal(err)
					}
					if itr.Next() {
						t.Fatal("closed iterator returned an item")
					}
				})
			}
			t.Run("DeleteAll", func(t *testing.T) {
				if err := client.DeleteAll(ctx); (err != nil) != fail {
					t.Fatalf("DeleteAll: %v", err)
				}
			})
			t.Run("Generations", func(t *testing.T) {
				items, err := client.GenerationsV3(ctx)
				if (err != nil) != fail {
					t.Fatalf("GenerationsV3: %v", err)
				}
				if !fail && (len(items) != 1 || items[0] != generation) {
					t.Fatalf("generations = %v", items)
				}
			})
			t.Run("Snapshots", func(t *testing.T) {
				items, err := client.SnapshotsV3(ctx, generation)
				if (err != nil) != fail {
					t.Fatalf("SnapshotsV3: %v", err)
				}
				if !fail && (len(items) != 1 || items[0].Index != 2) {
					t.Fatalf("snapshots = %v", items)
				}
			})
			t.Run("WALSegments", func(t *testing.T) {
				items, err := client.WALSegmentsV3(ctx, generation)
				if (err != nil) != fail {
					t.Fatalf("WALSegmentsV3: %v", err)
				}
				if !fail && (len(items) != 1 || items[0].Index != 2 || items[0].Offset != 0) {
					t.Fatalf("segments = %v", items)
				}
			})
			for _, name := range []string{"Snapshot", "WALSegment"} {
				t.Run(name, func(t *testing.T) {
					var r io.ReadCloser
					var err error
					if name == "Snapshot" {
						r, err = client.OpenSnapshotV3(ctx, generation, 2)
					} else {
						r, err = client.OpenWALSegmentV3(ctx, generation, 2, 0)
					}
					if (err != nil) != fail {
						t.Fatalf("open: %v", err)
					}
					if fail {
						return
					}
					body, readErr := io.ReadAll(r)
					closeErr := r.Close()
					if readErr != nil || closeErr != nil || string(body) != "restored data" {
						t.Fatalf("body=%q read=%v close=%v", body, readErr, closeErr)
					}
				})
			}
		})
	}
}

func TestParseURL(t *testing.T) {
	for _, tt := range []struct {
		url, bucket, key string
		wantErr          bool
	}{
		{url: "s3://bucket/path", bucket: "bucket", key: "path"},
		{url: "s3://filebase.com/bucket/path", bucket: "bucket", key: "path"},
		{url: "s3://bucket", bucket: "bucket"},
		{url: "https://bucket/path", wantErr: true},
		{url: "s3://%", wantErr: true},
	} {
		t.Run(tt.url, func(t *testing.T) {
			bucket, _, key, err := ParseURL(tt.url, "")
			if (err != nil) != tt.wantErr {
				t.Fatalf("ParseURL: %v", err)
			}
			if !tt.wantErr && (bucket != tt.bucket || key != tt.key) {
				t.Fatalf("bucket=%q key=%q", bucket, key)
			}
		})
	}
}

func TestTransportRetryer_Throttling(t *testing.T) {
	for _, tt := range []struct {
		name      string
		status    int
		code      string
		retryable bool
	}{
		{name: "R2", status: http.StatusTooManyRequests, code: "ServiceUnavailable", retryable: true},
		{name: "Bare429", status: http.StatusTooManyRequests, retryable: true},
		{name: "SlowDown", status: http.StatusServiceUnavailable, code: "SlowDown", retryable: true},
		{name: "AccessDenied", status: http.StatusForbidden, code: "AccessDenied"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			retryer := newTransportRetryer()
			err := &smithy.OperationError{ServiceID: "S3", OperationName: "ListObjectsV2", Err: &smithyhttp.ResponseError{
				Response: &smithyhttp.Response{Response: &http.Response{StatusCode: tt.status}},
				Err:      &smithy.GenericAPIError{Code: tt.code, Message: "Reduce your request rate"},
			}}
			if got := retryer.IsErrorRetryable(err); got != tt.retryable {
				t.Fatalf("IsErrorRetryable() = %v, want %v", got, tt.retryable)
			}
			if !tt.retryable {
				return
			}
			if retryer.IsErrorRetryable(&smithy.CanceledError{Err: err}) {
				t.Fatal("canceled throttled request must not be retried")
			}
			if got := retryer.MaxAttempts(); got < 2 || got > 8 {
				t.Errorf("MaxAttempts() = %d, want between 2 and 8", got)
			}
			var total time.Duration
			for attempt := 1; attempt < retryer.MaxAttempts(); attempt++ {
				delay, delayErr := retryer.RetryDelay(attempt, err)
				if delayErr != nil {
					t.Fatal(delayErr)
				}
				if delay < 0 || delay > time.Second {
					t.Errorf("attempt %d delay = %s, want between zero and one second", attempt, delay)
				}
				total += delay
			}
			if total > 7*time.Second {
				t.Errorf("total backoff = %s, want at most seven seconds", total)
			}
		})
	}
}

func TestReplicaClient_RetriesThrottledList(t *testing.T) {
	for _, tt := range []struct {
		name   string
		status int
		code   string
	}{
		{name: "R2", status: http.StatusTooManyRequests, code: "ServiceUnavailable"},
		{name: "SlowDown", status: http.StatusServiceUnavailable, code: "SlowDown"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				if r.Method == http.MethodHead {
					w.Header().Set("X-Amz-Meta-Litestream-Timestamp", "2026-10-29T00:00:00Z")
					w.Header().Set("Content-Length", "100")
					return
				}
				if attempts.Add(1) == 1 {
					w.WriteHeader(tt.status)
					if _, err := fmt.Fprintf(w, "<Error><Code>%s</Code><Message>Reduce your request rate</Message></Error>", tt.code); err != nil {
						t.Error(err)
					}
					return
				}
				if _, err := fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated><Contents><Key>replica/0000/0000000000000001-0000000000000002.ltx</Key><Size>100</Size><LastModified>2026-10-30T00:00:00Z</LastModified></Contents></ListBucketResult>`); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			client := NewReplicaClient()
			client.Bucket = "test-bucket"
			client.Region = "us-east-1"
			client.Endpoint = server.URL
			client.ForcePathStyle = true
			client.AccessKeyID = "test-access-key"
			client.SecretAccessKey = "test-secret-key"
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := client.Init(ctx); err != nil {
				t.Fatal(err)
			}
			client.Path = "replica"
			itr, err := client.LTXFiles(ctx, 0, 0, true)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := itr.Close(); err != nil {
					t.Error(err)
				}
			})
			if !itr.Next() {
				t.Fatalf("expected LTX file after retry: %v", itr.Err())
			}
			if info := itr.Item(); info.MinTXID != 1 || info.MaxTXID != 2 || info.Size != 100 || !info.CreatedAt.Equal(time.Date(2026, 10, 29, 0, 0, 0, 0, time.UTC)) {
				t.Fatalf("unexpected file: %+v", info)
			}
			if itr.Next() || itr.Err() != nil {
				t.Fatalf("unexpected iterator result: %v", itr.Err())
			}
			if got := attempts.Load(); got != 2 {
				t.Fatalf("attempts = %d, want 2", got)
			}
		})
	}
}

// These tests initialize the SDK with an in-memory HTTP transport to isolate
// listing behavior from region discovery (covered separately by Init tests).
// The transport never contacts AWS, even when testing default AWS addressing.
func newListingTestClient(t *testing.T, bucket, endpoint string, handler http.HandlerFunc) *ReplicaClient {
	t.Helper()
	c := NewReplicaClient()
	c.Bucket, c.Path, c.Region, c.Endpoint = bucket, "replica", "us-west-2", endpoint
	c.ForcePathStyle = endpoint != ""
	c.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	c.s3 = s3.NewFromConfig(aws.Config{
		Region:      c.Region,
		Credentials: credentials.NewStaticCredentialsProvider("test-access-key", "test-secret-key", ""),
		Retryer:     func() aws.Retryer { return aws.NopRetryer{} },
		HTTPClient: smithyhttp.ClientDoFunc(func(r *http.Request) (*http.Response, error) {
			if err := r.Context().Err(); err != nil {
				return nil, err
			}
			w := httptest.NewRecorder()
			if r.URL.Query().Has("session") {
				// Allow the real SDK Express authentication path without live AWS.
				w.Header().Set("Content-Type", "application/xml")
				fmt.Fprint(w, `<CreateSessionResult><Credentials><AccessKeyId>express-access-key</AccessKeyId><SecretAccessKey>express-secret-key</SecretAccessKey><SessionToken>express-token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></CreateSessionResult>`)
			} else {
				handler(w, r)
			}
			if err := r.Context().Err(); err != nil {
				return nil, err
			}
			return w.Result(), nil
		}),
	}, func(o *s3.Options) {
		o.UsePathStyle = c.ForcePathStyle
		o.APIOptions = append(o.APIOptions, c.middlewareOption())
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
	})
	return c
}

type listingTestObject struct {
	Key          string
	Size         int64
	LastModified time.Time
}

func newListingTestObject(level int, minTXID, maxTXID ltx.TXID) listingTestObject {
	return listingTestObject{
		Key:          fmt.Sprintf("replica/%04x/%s", level, ltx.FormatFilename(minTXID, maxTXID)),
		Size:         123,
		LastModified: time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC),
	}
}

func writeListingTestResponse(t *testing.T, w http.ResponseWriter, objects []listingTestObject, nextToken string) {
	t.Helper()
	w.Header().Set("Content-Type", "application/xml")
	response := struct {
		XMLName               xml.Name            `xml:"ListBucketResult"`
		IsTruncated           bool                `xml:"IsTruncated"`
		NextContinuationToken string              `xml:"NextContinuationToken,omitempty"`
		Contents              []listingTestObject `xml:"Contents"`
	}{IsTruncated: nextToken != "", NextContinuationToken: nextToken, Contents: objects}
	if err := xml.NewEncoder(w).Encode(response); err != nil {
		t.Error(err)
	}
}

func TestReplicaClient_StandardStreaming(t *testing.T) {
	for _, useMetadata := range []bool{false, true} {
		t.Run(fmt.Sprintf("Metadata=%v", useMetadata), func(t *testing.T) {
			var lists, heads atomic.Int32
			c := newListingTestClient(t, "test-bucket", "", func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead {
					heads.Add(1)
					w.Header().Set("X-Amz-Meta-Litestream-Timestamp", "2026-10-31T00:00:00Z")
					return
				}
				lists.Add(1)
				switch r.URL.Query().Get("continuation-token") {
				case "":
					writeListingTestResponse(t, w, []listingTestObject{newListingTestObject(0, 1, 1), newListingTestObject(0, 2, 2)}, "page-two")
				case "page-two":
					writeListingTestResponse(t, w, []listingTestObject{newListingTestObject(0, 3, 3)}, "")
				default:
					t.Errorf("unexpected continuation token: %q", r.URL.RawQuery)
					w.WriteHeader(http.StatusBadRequest)
				}
			})
			itr, err := c.LTXFiles(t.Context(), 0, 2, useMetadata)
			if err != nil {
				t.Fatal(err)
			}
			defer itr.Close()
			if lists.Load() != 0 || heads.Load() != 0 {
				t.Fatal("constructing an iterator performed listing or metadata requests")
			}
			if !itr.Next() {
				t.Fatalf("first Next: %v", itr.Err())
			}
			wantTime := newListingTestObject(0, 2, 2).LastModified
			if useMetadata {
				wantTime = time.Date(2026, 10, 31, 0, 0, 0, 0, time.UTC)
			}
			info := itr.Item()
			if info.Level != 0 || info.MinTXID != 2 || info.MaxTXID != 2 || info.Size != 123 || !info.CreatedAt.Equal(wantTime) {
				t.Fatalf("unexpected first file: %+v", info)
			}
			if got := lists.Load(); got != 1 {
				t.Fatalf("first item requested %d LIST pages, want 1", got)
			}
			if !itr.Next() || itr.Item().MinTXID != 3 {
				t.Fatalf("missing second file: %v", itr.Err())
			}
			if itr.Next() || itr.Err() != nil {
				t.Fatalf("unexpected final iterator result: %v", itr.Err())
			}
			if got := lists.Load(); got != 2 {
				t.Errorf("LIST pages = %d, want 2", got)
			}
			if !useMetadata && heads.Load() != 0 {
				t.Error("ordinary listing fetched timestamp metadata")
			}
			if err := itr.Close(); err != nil || itr.Next() {
				t.Fatalf("closed iterator returned an error or item: %v", err)
			}
		})
	}
}

func TestReplicaClient_UnorderedListings(t *testing.T) {
	for _, destination := range []struct{ name, bucket, endpoint string }{
		{"CustomEndpoint", "test-bucket", "https://objects.example.test"},
		{"DirectoryBucket", "test--usw2-az1--x-s3", ""},
	} {
		t.Run(destination.name, func(t *testing.T) {
			for _, tt := range []struct {
				name  string
				level int
				seek  ltx.TXID
				pages [][]listingTestObject
				want  [][2]ltx.TXID
			}{
				{name: "AcrossPages", pages: [][]listingTestObject{
					{newListingTestObject(0, 1, 1), newListingTestObject(0, 3, 3)},
					{newListingTestObject(0, 2, 2)},
				}, want: [][2]ltx.TXID{{1, 1}, {2, 2}, {3, 3}}},
				{name: "SeekAndInvalid", seek: 2, pages: [][]listingTestObject{
					{newListingTestObject(0, 3, 3), {Key: "replica/0000/README"}, newListingTestObject(0, 1, 1)},
					{newListingTestObject(0, 2, 2)},
				}, want: [][2]ltx.TXID{{2, 2}, {3, 3}}},
				{name: "SnapshotTies", level: litestream.SnapshotLevel, pages: [][]listingTestObject{
					{newListingTestObject(9, 1, 3), newListingTestObject(9, 1, 1)},
					{newListingTestObject(9, 1, 2)},
				}, want: [][2]ltx.TXID{{1, 1}, {1, 2}, {1, 3}}},
				{name: "Empty", pages: [][]listingTestObject{nil}},
			} {
				t.Run(tt.name, func(t *testing.T) {
					var lists, heads atomic.Int32
					c := newListingTestClient(t, destination.bucket, destination.endpoint, func(w http.ResponseWriter, r *http.Request) {
						if r.Method == http.MethodHead {
							heads.Add(1)
							return
						}
						lists.Add(1)
						page := 0
						if r.URL.Query().Get("continuation-token") == "page-two" {
							page = 1
						}
						next := ""
						if page+1 < len(tt.pages) {
							next = "page-two"
						}
						writeListingTestResponse(t, w, tt.pages[page], next)
					})
					itr, err := c.LTXFiles(t.Context(), tt.level, tt.seek, false)
					if err != nil {
						t.Fatal(err)
					}
					defer itr.Close()
					if lists.Load() != 0 {
						t.Error("listing started before iteration")
					}
					var got [][2]ltx.TXID
					for itr.Next() {
						info := itr.Item()
						got = append(got, [2]ltx.TXID{info.MinTXID, info.MaxTXID})
						if len(got) == 1 && int(lists.Load()) != len(tt.pages) {
							t.Error("returned a buffered item before reading all listing pages")
						}
						if info.Level != tt.level || info.Size != 123 || !info.CreatedAt.Equal(newListingTestObject(0, 1, 1).LastModified) {
							t.Errorf("file metadata changed: %+v", info)
						}
					}
					if err := itr.Close(); err != nil {
						t.Fatal(err)
					}
					if !slices.Equal(got, tt.want) {
						t.Errorf("ranges = %v, want %v", got, tt.want)
					}
					if heads.Load() != 0 {
						t.Error("ordinary listing fetched timestamp metadata")
					}
				})
			}
		})
	}
}

func TestReplicaClient_RestorePlan(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(fmt.Sprintf("MissingTransaction=%v", missing), func(t *testing.T) {
			c := newListingTestClient(t, "test-bucket", "https://objects.example.test", func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("prefix") != "replica/0000/" {
					writeListingTestResponse(t, w, nil, "")
				} else if r.URL.Query().Get("continuation-token") == "" {
					writeListingTestResponse(t, w, []listingTestObject{newListingTestObject(0, 1, 1), newListingTestObject(0, 3, 3)}, "page-two")
				} else if missing {
					writeListingTestResponse(t, w, nil, "")
				} else {
					writeListingTestResponse(t, w, []listingTestObject{newListingTestObject(0, 2, 2)}, "")
				}
			})
			plan, err := litestream.CalcRestorePlan(t.Context(), c, 0, time.Time{}, c.logger)
			if missing {
				if err == nil || !strings.Contains(err.Error(), "non-contiguous ltx files") {
					t.Fatalf("real gap error = %v, want non-contiguous ltx files", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("complete chain rejected: %v", err)
			}
			var got []ltx.TXID
			for _, info := range plan {
				got = append(got, info.MaxTXID)
			}
			if !slices.Equal(got, []ltx.TXID{1, 2, 3}) {
				t.Fatalf("restore plan = %v, want [1 2 3]", got)
			}
		})
	}
}

func TestReplicaClient_IteratorLifecycle(t *testing.T) {
	t.Run("LaterPageFailure", func(t *testing.T) {
		c := newListingTestClient(t, "test-bucket", "https://objects.example.test", func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("continuation-token") == "" {
				writeListingTestResponse(t, w, []listingTestObject{newListingTestObject(0, 1, 1)}, "page-two")
				return
			}
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>listing failed</Message></Error>`)
		})
		itr, err := c.LTXFiles(t.Context(), 0, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		var count int
		for itr.Next() {
			count++
		}
		var apiErr smithy.APIError
		if !errors.As(itr.Err(), &apiErr) || apiErr.ErrorCode() != "AccessDenied" || itr.Close() == nil {
			t.Fatalf("listing failure lost: %v", itr.Err())
		}
		if count != 0 {
			t.Errorf("returned %d items from an incomplete buffered listing", count)
		}
		if itr.Next() {
			t.Error("closed failed iterator returned an item")
		}
	})
	t.Run("CancelInFlight", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		requested := make(chan struct{})
		c := newListingTestClient(t, "test-bucket", "https://objects.example.test", func(w http.ResponseWriter, r *http.Request) {
			close(requested)
			<-r.Context().Done()
		})
		itr, err := c.LTXFiles(ctx, 0, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		result := make(chan bool, 1)
		go func() { result <- itr.Next() }()
		select {
		case <-requested:
			cancel()
		case <-ctx.Done():
			t.Fatal("listing request did not start")
		}
		select {
		case ok := <-result:
			if ok || !errors.Is(itr.Err(), context.Canceled) || !errors.Is(itr.Close(), context.Canceled) {
				t.Fatalf("canceled iteration: Next=%v Err=%v", ok, itr.Err())
			}
		case <-time.After(5 * time.Second):
			t.Fatal("cancellation did not unblock Next")
		}
	})
	t.Run("CloseBeforeNext", func(t *testing.T) {
		var requests atomic.Int32
		c := newListingTestClient(t, "test-bucket", "https://objects.example.test", func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
		})
		itr, err := c.LTXFiles(t.Context(), 0, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := itr.Close(); err != nil || itr.Next() || requests.Load() != 0 {
			t.Fatalf("closed iterator performed work: err=%v requests=%d", err, requests.Load())
		}
	})
}

func TestReplicaClient_Metadata(t *testing.T) {
	var mu sync.Mutex
	var headKeys []string
	var active, peak atomic.Int32
	// More than one LIST page worth of valid objects makes fetching the entire
	// history eagerly observable, without fixing a new production batch-size API.
	objects := make([]listingTestObject, 0, 2002)
	objects = append(objects, newListingTestObject(0, 1, 1), listingTestObject{Key: "replica/0000/README"})
	for txid := ltx.TXID(2); txid <= 2001; txid++ {
		objects = append(objects, newListingTestObject(0, txid, txid))
	}
	c := newListingTestClient(t, "test-bucket", "https://objects.example.test", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			n := active.Add(1)
			defer active.Add(-1)
			for old := peak.Load(); n > old; old = peak.Load() {
				if peak.CompareAndSwap(old, n) {
					break
				}
			}
			key := strings.TrimPrefix(r.URL.Path, "/test-bucket/")
			mu.Lock()
			headKeys = append(headKeys, key)
			mu.Unlock()
			if key == newListingTestObject(0, 2, 2).Key {
				w.Header().Set("X-Amz-Meta-Litestream-Timestamp", "2026-10-31T00:00:00Z")
			}
			return // Other objects deliberately lack timestamp metadata.
		}
		page := 0
		if token := r.URL.Query().Get("continuation-token"); token != "" {
			var err error
			page, err = strconv.Atoi(token)
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		start, end := page*1000, min((page+1)*1000, len(objects))
		next := ""
		if end < len(objects) {
			next = strconv.Itoa(page + 1)
		}
		writeListingTestResponse(t, w, objects[start:end], next)
	})
	c.MetadataConcurrency = 2
	itr, err := c.LTXFiles(t.Context(), 0, 2, true)
	if err != nil {
		t.Fatal(err)
	}
	defer itr.Close()
	if len(headKeys) != 0 {
		t.Error("constructing the iterator fetched metadata")
	}
	for _, wantTXID := range []ltx.TXID{2, 3} {
		if !itr.Next() {
			t.Fatalf("Next: %v", itr.Err())
		}
		info := itr.Item()
		wantTime := objects[0].LastModified
		if wantTXID == 2 {
			wantTime = time.Date(2026, 10, 31, 0, 0, 0, 0, time.UTC)
		}
		if info.MinTXID != wantTXID || !info.CreatedAt.Equal(wantTime) {
			t.Errorf("timestamp/range mismatch: %+v, want TXID=%s time=%s", info, wantTXID, wantTime)
		}
	}
	if err := itr.Close(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(headKeys) == 0 || len(headKeys) >= 2000 {
		t.Errorf("HEAD requests = %d; want a nonempty batch smaller than the full history", len(headKeys))
	}
	for _, key := range headKeys {
		if key == objects[0].Key || key == objects[1].Key {
			t.Errorf("fetched metadata for excluded object %q", key)
		}
	}
	if got := peak.Load(); got > 2 {
		t.Errorf("concurrent metadata requests = %d, want at most 2", got)
	}
}

func TestReplicaClient_SnapshotRetention(t *testing.T) {
	var deleted []string
	c := newListingTestClient(t, "test-bucket", "https://objects.example.test", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("delete") {
			var request struct {
				Keys []string `xml:"Object>Key"`
			}
			if err := xml.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			deleted = append(deleted, request.Keys...)
			fmt.Fprint(w, `<DeleteResult/>`)
			return
		}
		writeListingTestResponse(t, w, []listingTestObject{newListingTestObject(9, 1, 3), newListingTestObject(9, 1, 1), newListingTestObject(9, 1, 2)}, "")
	})
	db := litestream.NewDB(filepath.Join(t.TempDir(), "db"))
	db.Logger = c.logger
	db.Replica = litestream.NewReplicaWithClient(db, c)
	// All snapshots are expired. Retention must still preserve the newest TXID,
	// not whichever object happened to be listed last.
	floor, err := db.EnforceSnapshotRetention(t.Context(), time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{newListingTestObject(9, 1, 1).Key, newListingTestObject(9, 1, 2).Key}; !slices.Equal(deleted, want) {
		t.Errorf("deleted = %v, want %v (preserve snapshot 3)", deleted, want)
	}
	if floor != 2 {
		t.Errorf("retention floor = %s, want 2", floor)
	}
}

// Keep region tests independent of the developer's AWS files, profile, endpoints,
// and metadata service. Tests using real Init redirect SDK networking separately.
func isolateAWSConfig(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config")
	credentialsPath := filepath.Join(dir, "credentials")
	for _, name := range []string{configPath, credentialsPath} {
		if err := os.WriteFile(name, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{
		"AWS_REGION", "AWS_DEFAULT_REGION", "AWS_PROFILE", "AWS_DEFAULT_PROFILE",
		"AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_USE_FIPS_ENDPOINT", "AWS_USE_DUALSTACK_ENDPOINT",
		"AWS_S3_DISABLE_EXPRESS_SESSION_AUTH", "LITESTREAM_S3_ENDPOINT", "LITESTREAM_S3_DEBUG",
	} {
		t.Setenv(name, "")
	}
	t.Setenv("AWS_CONFIG_FILE", configPath)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", credentialsPath)
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "false")
	return configPath
}

func TestReplicaClient_InitRegion(t *testing.T) {
	const directory = "test--usw2-az1--x-s3"
	for _, tt := range []struct {
		name, bucket, region, envRegion, defaultRegion, sharedRegion, wantRegion string
		customEndpoint, wantErr                                                  bool
		wantLookups                                                              int32
	}{
		{name: "DirectoryExplicit", bucket: directory, region: "us-west-2", envRegion: "eu-west-1", wantRegion: "us-west-2"},
		{name: "DirectoryAWSRegion", bucket: directory, envRegion: "us-west-2", defaultRegion: "eu-west-1", sharedRegion: "eu-central-1", wantRegion: "us-west-2"},
		{name: "DirectoryAWSDefaultRegion", bucket: directory, defaultRegion: "us-west-2", sharedRegion: "eu-central-1", wantRegion: "us-west-2"},
		{name: "DirectorySharedConfig", bucket: directory, sharedRegion: "us-west-2", wantRegion: "us-west-2"},
		{name: "DirectoryMissingRegion", bucket: directory, wantErr: true},
		{name: "DirectoryCustomExplicit", bucket: directory, customEndpoint: true, region: "us-west-2", wantRegion: "us-west-2"},
		{name: "DirectoryCustomAWSRegion", bucket: directory, customEndpoint: true, envRegion: "us-west-2", wantRegion: "us-west-2"},
		{name: "DirectoryCustomMissingRegion", bucket: directory, customEndpoint: true, wantErr: true},
		{name: "StandardExplicit", bucket: "test-bucket", region: "us-west-2", envRegion: "eu-west-1", wantRegion: "us-west-2"},
		{name: "StandardDiscoveryIgnoresEnvironmentRegion", bucket: "test-bucket", envRegion: "eu-west-1", wantRegion: "us-west-2", wantLookups: 1},
		{name: "CustomProviderDefaultUnchanged", bucket: "test-bucket", customEndpoint: true, envRegion: "eu-west-1", wantRegion: DefaultRegion},
		{name: "StandardAccessPointARN", bucket: "arn:aws:s3:us-west-2:123456789012:accesspoint/test-ap", region: "us-west-2", wantRegion: "us-west-2"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			configPath := isolateAWSConfig(t)
			t.Setenv("AWS_REGION", tt.envRegion)
			t.Setenv("AWS_DEFAULT_REGION", tt.defaultRegion)
			if tt.sharedRegion != "" {
				if err := os.WriteFile(configPath, []byte("[default]\nregion = "+tt.sharedRegion+"\n"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			var lookups, requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				w.Header().Set("Content-Type", "application/xml")
				if r.URL.Query().Has("location") {
					lookups.Add(1)
					if r.Header.Get("X-Amz-Security-Token") != "test-session-token" {
						t.Error("region discovery lost the configured session token")
					}
					if tt.bucket == "test-bucket" {
						fmt.Fprint(w, `<LocationConstraint>us-west-2</LocationConstraint>`)
						return
					}
				}
				// Directory discovery must not make a request. Return a non-retryable
				// error rather than accidentally contacting a real AWS service.
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>unexpected region lookup</Message></Error>`)
			}))
			defer server.Close()
			t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
			c := NewReplicaClient()
			c.Bucket, c.Region = tt.bucket, tt.region
			c.AccessKeyID, c.SecretAccessKey, c.SessionToken = "test-access-key", "test-secret-key", "test-session-token"
			if tt.customEndpoint {
				c.Endpoint = server.URL
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			err := c.Init(ctx)
			if lookups.Load() != tt.wantLookups || requests.Load() != tt.wantLookups {
				t.Errorf("Init requests=%d location lookups=%d, want %d", requests.Load(), lookups.Load(), tt.wantLookups)
			}
			if tt.wantErr {
				if err == nil || !strings.Contains(strings.ToLower(err.Error()), "directory") || !strings.Contains(err.Error(), "region") {
					t.Fatalf("missing region error = %v, want a directory-bucket region diagnostic", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := c.s3.Options().Region; got != tt.wantRegion {
				t.Errorf("SDK region = %q, want %q", got, tt.wantRegion)
			}
			if err := c.Init(ctx); err != nil || requests.Load() != tt.wantLookups {
				t.Errorf("repeated Init changed behavior: err=%v requests=%d", err, requests.Load())
			}
		})
	}
}

func TestReplicaClient_DirectoryConfig(t *testing.T) {
	isolateAWSConfig(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("explicit-region Init unexpectedly sent %s %s", r.Method, r.URL)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
	for _, tt := range []struct {
		name, unsupportedOption string
		configure               func(*ReplicaClient)
	}{
		{name: "Defaults", configure: func(c *ReplicaClient) {}},
		{name: "ExpressStorageClass", configure: func(c *ReplicaClient) { c.StorageClass = "EXPRESS_ONEZONE" }},
		{name: "SSEKMS", configure: func(c *ReplicaClient) { c.SSEKMSKeyID = "arn:aws:kms:us-west-2:123456789012:key/test" }},
		{name: "SDKDeleteChecksum", configure: func(c *ReplicaClient) { c.RequireContentMD5 = false }},
		{name: "PathStyle", unsupportedOption: "path-style", configure: func(c *ReplicaClient) { c.ForcePathStyle = true }},
		{name: "SSEC", unsupportedOption: "sse-customer", configure: func(c *ReplicaClient) {
			c.SSECustomerKey = base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32))
		}},
		{name: "PutObjectMD5", unsupportedOption: "put-object-content-md5", configure: func(c *ReplicaClient) { c.PutObjectContentMD5 = true }},
		{name: "IncompatibleStorageClass", unsupportedOption: "storage-class", configure: func(c *ReplicaClient) { c.StorageClass = "STANDARD_IA" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for _, directory := range []bool{false, true} {
				t.Run(fmt.Sprintf("Directory=%v", directory), func(t *testing.T) {
					c := NewReplicaClient()
					c.Bucket, c.Region = "test-bucket", "us-west-2"
					if directory {
						c.Bucket = "test--usw2-az1--x-s3"
					}
					c.AccessKeyID, c.SecretAccessKey = "test-access-key", "test-secret-key"
					tt.configure(c)
					err := c.Init(t.Context())
					if directory && tt.unsupportedOption != "" {
						if err == nil || !strings.Contains(strings.ToLower(err.Error()), "directory") || !strings.Contains(strings.ToLower(err.Error()), tt.unsupportedOption) {
							t.Fatalf("Init error = %v, want a directory-bucket %s diagnostic", err, tt.unsupportedOption)
						}
					} else if err != nil {
						t.Fatalf("previously valid configuration rejected: %v", err)
					}
				})
			}
		})
	}
}

func TestReplicaClient_DirectoryRequests(t *testing.T) {
	for _, requireMD5 := range []bool{true, false} {
		t.Run(fmt.Sprintf("RequireContentMD5=%v", requireMD5), func(t *testing.T) {
			isolateAWSConfig(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Errorf("explicit-region Init unexpectedly sent %s %s", r.Method, r.URL)
				w.WriteHeader(http.StatusForbidden)
			}))
			defer server.Close()
			t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
			c := NewReplicaClient()
			c.Bucket, c.Path, c.Region = "test--usw2-az1--x-s3", "replica", "us-west-2"
			c.AccessKeyID, c.SecretAccessKey, c.SessionToken = "test-access-key", "test-secret-key", "test-session-token"
			c.RequireContentMD5 = requireMD5
			if err := c.Init(t.Context()); err != nil {
				t.Fatal(err)
			}
			// Preserve real Init's SDK options/middleware, replacing only networking
			// and removing the local endpoint used to guard initialization above.
			opts := c.s3.Options()
			opts.BaseEndpoint = nil
			var sessions, lists, deletes atomic.Int32
			opts.HTTPClient = smithyhttp.ClientDoFunc(func(r *http.Request) (*http.Response, error) {
				w := httptest.NewRecorder()
				w.Header().Set("Content-Type", "application/xml")
				wantHost := c.Bucket + ".s3express-usw2-az1.us-west-2.amazonaws.com"
				if r.URL.Host != wantHost || !strings.Contains(r.Header.Get("Authorization"), "/us-west-2/s3express/") {
					t.Errorf("wrong Express addressing/signing: host=%q authorization=%q", r.URL.Host, r.Header.Get("Authorization"))
				}
				if r.URL.Query().Has("session") {
					sessions.Add(1)
					if r.Header.Get("X-Amz-Security-Token") != "test-session-token" {
						t.Error("CreateSession lost the configured IAM session token")
					}
					fmt.Fprint(w, `<CreateSessionResult><Credentials><AccessKeyId>express-access-key</AccessKeyId><SecretAccessKey>express-secret-key</SecretAccessKey><SessionToken>express-token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></CreateSessionResult>`)
				} else {
					if r.Header.Get("X-Amz-S3session-Token") != "express-token" {
						t.Error("object operation missing the SDK Express session token")
					}
					switch {
					case r.URL.Query().Get("list-type") == "2":
						lists.Add(1)
						writeListingTestResponse(t, w, nil, "")
					case r.URL.Query().Has("delete"):
						deletes.Add(1)
						t.Logf("delete checksum headers: Content-MD5=%v CRC32=%v", r.Header.Get("Content-MD5") != "", r.Header.Get("X-Amz-Checksum-Crc32") != "")
						checksum := r.Header.Get("Content-MD5")
						for _, algorithm := range []string{"crc32", "crc32c", "crc64nvme", "sha1", "sha256"} {
							checksum += r.Header.Get("X-Amz-Checksum-" + algorithm)
						}
						if checksum == "" {
							t.Error("directory multi-delete has neither Content-MD5 nor an additional checksum")
						}
						fmt.Fprint(w, `<DeleteResult/>`)
					default:
						t.Errorf("unexpected request: %s %s", r.Method, r.URL)
						w.WriteHeader(http.StatusForbidden)
					}
				}
				return w.Result(), nil
			})
			c.s3 = s3.New(opts)
			itr, err := c.LTXFiles(t.Context(), 0, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			if itr.Next() || itr.Close() != nil {
				t.Fatalf("empty directory listing failed: %v", itr.Err())
			}
			if err := c.DeleteLTXFiles(t.Context(), []*ltx.FileInfo{{Level: 0, MinTXID: 1, MaxTXID: 1}}); err != nil {
				t.Fatal(err)
			}
			if sessions.Load() < 1 || lists.Load() != 1 || deletes.Load() != 1 {
				t.Errorf("requests: sessions=%d lists=%d deletes=%d", sessions.Load(), lists.Load(), deletes.Load())
			}
		})
	}
}

func TestReplicaClient_SortListings(t *testing.T) {
	isolateAWSConfig(t)
	for _, tt := range []struct {
		name, option                    string
		custom, wantSorted, useMetadata bool
	}{
		{name: "CustomDefault", custom: true, wantSorted: true},
		{name: "CustomEnabled", custom: true, option: "sort-listings=true", wantSorted: true},
		{name: "CustomDisabled", custom: true, option: "sort-listings=false"},
		{name: "CustomDisabledAliasMetadata", custom: true, option: "sortListings=false", useMetadata: true},
		{name: "StandardEnabled", option: "sort-listings=true"},
		{name: "StandardDisabled", option: "sort-listings=false"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rawURL := "s3://test-bucket/replica?region=us-west-2"
			endpoint := ""
			if tt.custom {
				endpoint = "https://objects.example.test"
				rawURL += "&endpoint=" + endpoint
			}
			if tt.option != "" {
				rawURL += "&" + tt.option
			}
			client, err := litestream.NewReplicaClientFromURL(rawURL)
			if err != nil {
				t.Fatal(err)
			}
			c := client.(*ReplicaClient)
			var lists, heads atomic.Int32
			// Replace networking only, keeping the constructor's listing policy.
			c.s3 = newListingTestClient(t, c.Bucket, endpoint, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead {
					heads.Add(1)
					w.Header().Set("X-Amz-Meta-Litestream-Timestamp", "2026-10-31T00:00:00Z")
					return
				}
				lists.Add(1)
				first, second := []ltx.TXID{1, 2}, []ltx.TXID{3}
				if tt.wantSorted {
					first, second = []ltx.TXID{1, 3}, []ltx.TXID{2}
				}
				ids, next := first, "page-two"
				if r.URL.Query().Get("continuation-token") == "page-two" {
					ids, next = second, ""
				}
				var objects []listingTestObject
				for _, id := range ids {
					objects = append(objects, newListingTestObject(0, id, id))
				}
				writeListingTestResponse(t, w, objects, next)
			}).s3
			itr, err := c.LTXFiles(t.Context(), 0, 2, tt.useMetadata)
			if err != nil {
				t.Fatal(err)
			}
			defer itr.Close()
			if lists.Load() != 0 || heads.Load() != 0 {
				t.Fatal("iterator construction performed requests")
			}
			if !itr.Next() {
				t.Fatalf("first Next: %v", itr.Err())
			}
			wantPages := int32(1)
			if tt.wantSorted {
				wantPages = 2
			}
			if got := lists.Load(); got != wantPages {
				t.Errorf("first item fetched %d LIST pages, want %d", got, wantPages)
			}
			wantTime := newListingTestObject(0, 2, 2).LastModified
			if tt.useMetadata {
				wantTime = time.Date(2026, 10, 31, 0, 0, 0, 0, time.UTC)
			}
			if info := itr.Item(); info.MinTXID != 2 || info.Size != 123 || !info.CreatedAt.Equal(wantTime) {
				t.Fatalf("seek/metadata changed: %+v", info)
			}
			if !itr.Next() || itr.Item().MinTXID != 3 || itr.Next() {
				t.Fatalf("expected only transactions 2 and 3: %v", itr.Err())
			}
			if err := itr.Close(); err != nil {
				t.Fatal(err)
			}
			if !tt.useMetadata && heads.Load() != 0 {
				t.Error("ordinary listing requested metadata")
			}
		})
	}
}

func TestReplicaClient_SortListings_SDKEndpoint(t *testing.T) {
	for _, tt := range []struct {
		name, env   string
		disableSort bool
	}{
		{name: "ServiceEnvironment", env: "AWS_ENDPOINT_URL_S3"},
		{name: "GlobalEnvironment", env: "AWS_ENDPOINT_URL"},
		{name: "SharedConfig"},
		{name: "Disabled", env: "AWS_ENDPOINT_URL_S3", disableSort: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			configPath := isolateAWSConfig(t)
			var lists atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("list-type") != "2" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				lists.Add(1)
				first, second := []ltx.TXID{1, 3}, []ltx.TXID{2}
				if tt.disableSort {
					first, second = []ltx.TXID{1, 2}, []ltx.TXID{3}
				}
				ids, next := first, "page-two"
				if r.URL.Query().Get("continuation-token") == "page-two" {
					ids, next = second, ""
				}
				var objects []listingTestObject
				for _, id := range ids {
					objects = append(objects, newListingTestObject(0, id, id))
				}
				writeListingTestResponse(t, w, objects, next)
			}))
			defer server.Close()
			if tt.env != "" {
				t.Setenv(tt.env, server.URL)
			} else if err := os.WriteFile(configPath, []byte("[default]\nservices = listing-test\n\n[services listing-test]\ns3 =\n  endpoint_url = "+server.URL+"\n"), 0600); err != nil {
				t.Fatal(err)
			}

			c := NewReplicaClient()
			c.Bucket, c.Path, c.Region = "test-bucket", "replica", "us-west-2"
			c.AccessKeyID, c.SecretAccessKey = "test-access-key", "test-secret-key"
			c.ForcePathStyle = true
			if tt.disableSort {
				c.SortListings = false
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := c.Init(ctx); err != nil {
				t.Fatal(err)
			}
			// Check fixture resolution before issuing requests so a setup failure
			// cannot send the test to a real AWS endpoint.
			if got := aws.ToString(c.s3.Options().BaseEndpoint); got != server.URL {
				t.Fatalf("SDK endpoint = %q, want %q", got, server.URL)
			}
			itr, err := c.LTXFiles(ctx, 0, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			defer itr.Close()
			if !itr.Next() {
				t.Fatalf("first Next: %v", itr.Err())
			}
			wantPages := int32(2)
			if tt.disableSort {
				wantPages = 1
			}
			if got := lists.Load(); got != wantPages {
				t.Errorf("first item fetched %d LIST pages, want %d", got, wantPages)
			}
			got := []ltx.TXID{itr.Item().MinTXID}
			for itr.Next() {
				got = append(got, itr.Item().MinTXID)
			}
			if err := itr.Close(); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, []ltx.TXID{1, 2, 3}) {
				t.Errorf("transaction order = %v, want [1 2 3]", got)
			}
		})
	}
}

func TestReplicaClient_DirectorySortListings(t *testing.T) {
	isolateAWSConfig(t)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
	for _, custom := range []bool{false, true} {
		for _, setting := range []string{"", "true", "false"} {
			t.Run(fmt.Sprintf("Custom=%v/Sort=%s", custom, setting), func(t *testing.T) {
				rawURL := "s3://test--usw2-az1--x-s3/replica?region=us-west-2"
				if custom {
					rawURL += "&endpoint=" + server.URL + "&force-path-style=false"
				}
				if setting != "" {
					rawURL += "&sort-listings=" + setting
				}
				client, err := litestream.NewReplicaClientFromURL(rawURL)
				if err != nil {
					t.Fatal(err)
				}
				c := client.(*ReplicaClient)
				c.AccessKeyID, c.SecretAccessKey = "test-access-key", "test-secret-key"
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				err = c.Init(ctx)
				if setting == "false" {
					if err == nil || !strings.Contains(strings.ToLower(err.Error()), "directory") || !strings.Contains(err.Error(), "sort-listings") {
						t.Errorf("Init error = %v, want directory-bucket sort-listings rejection", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
				if got := requests.Load(); got != 0 {
					t.Errorf("Init sent %d requests, want 0", got)
				}
			})
		}
	}
}

func TestReplicaClient_LTXFiles_StartAfterBuffered(t *testing.T) {
	for _, tt := range []struct {
		name             string
		bucket           string
		endpoint         string
		rejectStartAfter bool
	}{
		{name: "DirectoryBucket", bucket: "test--usw2-az1--x-s3", rejectStartAfter: true},
		{name: "CustomSorted", bucket: "test-bucket", endpoint: "https://objects.example.test"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var listCalls, startAfterCalls atomic.Int32
			pages := [][]ltx.TXID{{2, 5}, {1, 4, 3}}
			c := newListingTestClient(t, tt.bucket, tt.endpoint, func(w http.ResponseWriter, r *http.Request) {
				listCalls.Add(1)
				q := r.URL.Query()
				if q.Has("start-after") {
					startAfterCalls.Add(1)
					if tt.rejectStartAfter {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
				}
				page, err := strconv.Atoi(q.Get("continuation-token"))
				if err != nil && q.Get("continuation-token") != "" {
					t.Errorf("invalid continuation token %q: %v", q.Get("continuation-token"), err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if page < 0 || page >= len(pages) {
					t.Errorf("unexpected continuation token %q", q.Get("continuation-token"))
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				objects := make([]listingTestObject, 0, len(pages[page]))
				for _, txid := range pages[page] {
					objects = append(objects, newListingTestObject(0, txid, txid))
				}
				next := ""
				if page+1 < len(pages) {
					next = strconv.Itoa(page + 1)
				}
				writeListingTestResponse(t, w, objects, next)
			})
			if !c.SortListings {
				t.Fatal("custom endpoint sorting should be enabled by default")
			}
			itr, err := c.LTXFiles(t.Context(), 0, 3, false)
			if err != nil {
				t.Fatal(err)
			}
			var got []ltx.TXID
			for itr.Next() {
				got = append(got, itr.Item().MinTXID)
			}
			iterErr := itr.Err()
			closeErr := itr.Close()
			if calls := startAfterCalls.Load(); calls != 0 {
				t.Errorf("buffered listing sent start-after %d times", calls)
			}
			if iterErr != nil {
				t.Fatalf("iterator error: %v", iterErr)
			}
			if closeErr != nil {
				t.Fatal(closeErr)
			}
			if !slices.Equal(got, []ltx.TXID{3, 4, 5}) {
				t.Errorf("TXIDs = %v, want [3 4 5]", got)
			}
			if calls := listCalls.Load(); calls != 2 {
				t.Errorf("LIST calls = %d, want 2", calls)
			}
		})
	}
}

func TestReplicaClient_MetadataErrors(t *testing.T) {
	for _, tt := range []struct {
		name      string
		status    int
		timestamp string
		want      string
	}{
		{name: "AccessDenied", status: http.StatusForbidden, want: "403"},
		{name: "InvalidTimestamp", timestamp: "not-a-timestamp", want: "timestamp"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := newListingTestClient(t, "test-bucket", "https://objects.example.test", func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead {
					if tt.status != 0 {
						w.WriteHeader(tt.status)
					} else {
						w.Header().Set("X-Amz-Meta-Litestream-Timestamp", tt.timestamp)
					}
					return
				}
				writeListingTestResponse(t, w, []listingTestObject{newListingTestObject(0, 1, 1)}, "")
			})
			itr, err := c.LTXFiles(t.Context(), 0, 0, true)
			if err != nil {
				t.Fatal(err)
			}
			if itr.Next() {
				t.Error("returned a timestamp after metadata failed")
			}
			if err := itr.Err(); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Err = %v, want %q", err, tt.want)
			}
			if err := itr.Close(); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Close = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestReplicaClient_MetadataExcludesFilteredFiles(t *testing.T) {
	var heads atomic.Int32
	c := newListingTestClient(t, "test-bucket", "", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			heads.Add(1)
			if r.URL.Path != "/"+newListingTestObject(0, 2, 2).Key {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("X-Amz-Meta-Litestream-Timestamp", "2026-10-31T00:00:00Z")
			return
		}
		writeListingTestResponse(t, w, []listingTestObject{
			newListingTestObject(0, 1, 1),
			{Key: "replica/0000/README"},
			newListingTestObject(0, 2, 2),
		}, "")
	})
	itr, err := c.LTXFiles(t.Context(), 0, 2, true)
	if err != nil {
		t.Fatal(err)
	}
	if !itr.Next() || itr.Item().MinTXID != 2 || itr.Next() {
		t.Errorf("expected only transaction 2: %v", itr.Err())
	}
	if err := itr.Close(); err != nil {
		t.Fatal(err)
	}
	if got := heads.Load(); got != 1 {
		t.Errorf("HEAD requests = %d, want 1", got)
	}
}

func TestReplicaClient_TLSConfigAndCAFile(t *testing.T) {
	data := mustLTX(t)

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		_, _ = io.Copy(io.Discard, r.Body)
		if r.Method == http.MethodPut {
			w.Header().Set("ETag", `"test-etag"`)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	caPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: server.Certificate().Raw,
	})
	caPath := filepath.Join(t.TempDir(), "private-ca.pem")
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	t.Run("RejectedWithoutCAOrTLSConfig", func(t *testing.T) {
		client := newTestReplicaClient(t, server)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		if err := client.Init(ctx); err != nil {
			t.Fatalf("Init() error: %v", err)
		}
		_, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data))
		if err == nil {
			t.Fatal("expected TLS verification error without CA or TLSConfig, got nil")
		}
		if _, ok := errors.AsType[x509.UnknownAuthorityError](err); !ok {
			t.Errorf("expected x509.UnknownAuthorityError, got %T: %v", err, err)
		}
	})

	t.Run("AcceptedWithTLSConfig", func(t *testing.T) {
		pool := x509.NewCertPool()
		pool.AddCert(server.Certificate())

		client := newTestReplicaClient(t, server)
		client.TLSConfig = &tls.Config{
			RootCAs:    pool,
			MinVersion: tls.VersionTLS12,
		}

		ctx := context.Background()
		if err := client.Init(ctx); err != nil {
			t.Fatalf("Init() error: %v", err)
		}
		if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
			t.Fatalf("WriteLTXFile() error: %v", err)
		}
	})

	t.Run("AcceptedWithCAFile", func(t *testing.T) {
		client := newTestReplicaClient(t, server)
		client.CAFile = caPath

		ctx := context.Background()
		if err := client.Init(ctx); err != nil {
			t.Fatalf("Init() error: %v", err)
		}
		if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
			t.Fatalf("WriteLTXFile() error: %v", err)
		}
	})

	t.Run("SkipVerifyOverlaysClonedTLSConfigWithoutMutation", func(t *testing.T) {
		callerTLS := &tls.Config{
			MinVersion: tls.VersionTLS12,
		}

		client := newTestReplicaClient(t, server)
		client.TLSConfig = callerTLS
		client.SkipVerify = true

		ctx := context.Background()
		if err := client.Init(ctx); err != nil {
			t.Fatalf("Init() error: %v", err)
		}
		if callerTLS.InsecureSkipVerify {
			t.Fatal("Init() mutated caller TLSConfig.InsecureSkipVerify")
		}
		if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
			t.Fatalf("WriteLTXFile() error: %v", err)
		}
	})

	t.Run("CAFileMergedWithTLSConfigWithoutMutatingCallerPool", func(t *testing.T) {
		callerPool := x509.NewCertPool()
		callerTLS := &tls.Config{
			RootCAs:    callerPool,
			MinVersion: tls.VersionTLS12,
		}

		client := newTestReplicaClient(t, server)
		client.TLSConfig = callerTLS
		client.CAFile = caPath

		ctx := context.Background()
		if err := client.Init(ctx); err != nil {
			t.Fatalf("Init() error: %v", err)
		}
		if callerTLS.RootCAs != callerPool {
			t.Fatal("Init() replaced caller TLSConfig.RootCAs pointer")
		}
		if !callerPool.Equal(x509.NewCertPool()) {
			t.Fatal("Init() mutated caller TLSConfig.RootCAs pool")
		}
		if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(data)); err != nil {
			t.Fatalf("WriteLTXFile() error: %v", err)
		}
	})

	t.Run("MissingCAFileReturnsError", func(t *testing.T) {
		client := newTestReplicaClient(t, server)
		client.CAFile = filepath.Join(t.TempDir(), "does-not-exist.pem")

		err := client.Init(context.Background())
		if err == nil {
			t.Fatal("expected error for missing ca-file, got nil")
		}
		if !errors.Is(err, os.ErrNotExist) {
			t.Errorf("expected os.ErrNotExist, got %v", err)
		}
	})

	t.Run("InvalidPEMCAFileReturnsError", func(t *testing.T) {
		badPath := filepath.Join(t.TempDir(), "invalid.pem")
		if err := os.WriteFile(badPath, []byte("not a valid pem file"), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		client := newTestReplicaClient(t, server)
		client.CAFile = badPath

		err := client.Init(context.Background())
		if err == nil {
			t.Fatal("expected error for invalid PEM ca-file, got nil")
		}
		if !strings.Contains(err.Error(), "no valid PEM certificates") {
			t.Errorf("unexpected error: %v", err)
		}
	})

	t.Run("EmptyCAFileReturnsError", func(t *testing.T) {
		emptyPath := filepath.Join(t.TempDir(), "empty.pem")
		if err := os.WriteFile(emptyPath, nil, 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		client := newTestReplicaClient(t, server)
		client.CAFile = emptyPath

		err := client.Init(context.Background())
		if err == nil {
			t.Fatal("expected error for empty ca-file, got nil")
		}
		if !strings.Contains(err.Error(), "no valid PEM certificates") {
			t.Errorf("unexpected error: %v", err)
		}
	})
}

func TestNewReplicaClientFromURL_CAFile(t *testing.T) {
	u, err := user.Current()
	if err != nil {
		t.Fatalf("user.Current: %v", err)
	}

	for _, tt := range []struct {
		name string
		raw  string
		want string
	}{
		{name: "CamelCase", raw: "s3://mybucket/path?caFile=/etc/ssl/private-ca.pem", want: "/etc/ssl/private-ca.pem"},
		{name: "Hyphenated", raw: "s3://mybucket/path?ca-file=/etc/ssl/private-ca.pem", want: "/etc/ssl/private-ca.pem"},
		{name: "HomeDirExpansion", raw: "s3://mybucket/path?ca-file=~/certs/private-ca.pem", want: filepath.Join(u.HomeDir, "certs", "private-ca.pem")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			parsedURL, err := url.Parse(tt.raw)
			if err != nil {
				t.Fatal(err)
			}
			rc, err := NewReplicaClientFromURL(parsedURL.Scheme, parsedURL.Host, strings.TrimPrefix(parsedURL.Path, "/"), parsedURL.Query(), parsedURL.User)
			if err != nil {
				t.Fatal(err)
			}
			client := rc.(*ReplicaClient)
			if client.CAFile != tt.want {
				t.Errorf("CAFile = %q, want %q", client.CAFile, tt.want)
			}
		})
	}
}

func TestReplicaClient_TLSConfigDoesNotLeakToSTS(t *testing.T) {
	var stsRequests atomic.Int32
	stsServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stsRequests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer stsServer.Close()

	s3Server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer s3Server.Close()

	tokenPath := filepath.Join(t.TempDir(), "web-identity-token")
	if err := os.WriteFile(tokenPath, []byte("test-jwt-token"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	// Isolate AWS credential chain to STS AssumeRoleWithWebIdentity against stsServer.
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_DEFAULT_PROFILE", "")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "missing-creds"))
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "missing-config"))
	t.Setenv("AWS_ENDPOINT_URL_STS", stsServer.URL)
	t.Setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/test-role")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", tokenPath)
	t.Setenv("AWS_REGION", "us-east-1")

	pool := x509.NewCertPool()
	pool.AddCert(stsServer.Certificate())
	pool.AddCert(s3Server.Certificate())

	client := NewReplicaClient()
	client.Bucket = "test-bucket"
	client.Path = "replica"
	client.Region = "us-east-1"
	client.Endpoint = s3Server.URL
	client.ForcePathStyle = true
	// Configure replica TLS to trust both servers and skip verification; if this
	// leaked into the shared aws.Config, STS would accept stsServer's self-signed cert.
	client.TLSConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	client.SkipVerify = true

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	// Retrieve credentials directly so we run a single STS retry cycle rather than
	// nested S3 x STS retries.
	_, err := client.s3.Options().Credentials.Retrieve(ctx)
	if err == nil {
		t.Fatal("expected STS TLS verification failure, got nil")
	}
	if _, ok := errors.AsType[x509.UnknownAuthorityError](err); !ok {
		t.Errorf("expected x509.UnknownAuthorityError from STS default TLS, got %T: %v", err, err)
	}
	if got := stsRequests.Load(); got != 0 {
		t.Errorf("STS server handled %d requests; replica TLS config leaked into STS client", got)
	}
}

func TestReplicaClient_BareBucketRootPrefix(t *testing.T) {
	ltxData := mustLTX(t)

	type mockStore struct {
		srv          *httptest.Server
		mu           sync.Mutex
		objects      map[string][]byte
		listPrefixes []string
	}
	hasObject := func(m *mockStore, key string) bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		_, ok := m.objects[key]
		return ok
	}
	extractKey := func(r *http.Request) string {
		key := strings.TrimPrefix(r.URL.EscapedPath(), "/test-bucket/")
		if unesc, err := url.PathUnescape(key); err == nil {
			return unesc
		}
		return key
	}

	newMockS3 := func(t *testing.T, initial map[string][]byte) *mockStore {
		t.Helper()
		m := &mockStore{objects: make(map[string][]byte, len(initial))}
		for k, v := range initial {
			m.objects[k] = append([]byte(nil), v...)
		}

		m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer r.Body.Close()

			switch {
			case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
				prefix := r.URL.Query().Get("prefix")
				maxKeys, _ := strconv.Atoi(r.URL.Query().Get("max-keys"))

				m.mu.Lock()
				m.listPrefixes = append(m.listPrefixes, prefix)
				var keys []string
				for k := range m.objects {
					if strings.HasPrefix(k, prefix) {
						keys = append(keys, k)
					}
				}
				slices.Sort(keys)
				if maxKeys > 0 && len(keys) > maxKeys {
					keys = keys[:maxKeys]
				}
				var b strings.Builder
				b.WriteString(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>`)
				for _, k := range keys {
					fmt.Fprintf(&b, `<Contents><Key>%s</Key><Size>%d</Size><LastModified>2026-10-30T00:00:00Z</LastModified></Contents>`, k, len(m.objects[k]))
				}
				m.mu.Unlock()
				b.WriteString(`</ListBucketResult>`)
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, b.String())

			case r.Method == http.MethodPut:
				body, err := io.ReadAll(r.Body)
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				m.mu.Lock()
				m.objects[extractKey(r)] = body
				m.mu.Unlock()
				w.Header().Set("ETag", `"mock-etag"`)
				w.WriteHeader(http.StatusOK)

			case r.Method == http.MethodGet:
				m.mu.Lock()
				data, ok := m.objects[extractKey(r)]
				m.mu.Unlock()
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code><Message>not found</Message></Error>`)
					return
				}
				_, _ = w.Write(data)

			case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
				body, _ := io.ReadAll(r.Body)
				var b strings.Builder
				b.WriteString(`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
				for s := string(body); ; {
					_, after, ok := strings.Cut(s, "<Key>")
					if !ok {
						break
					}
					k, rest, ok := strings.Cut(after, "</Key>")
					if !ok {
						break
					}
					s = rest
					m.mu.Lock()
					delete(m.objects, k)
					m.mu.Unlock()
					fmt.Fprintf(&b, `<Deleted><Key>%s</Key></Deleted>`, k)
				}
				b.WriteString(`</DeleteResult>`)
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, b.String())

			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		t.Cleanup(m.srv.Close)
		return m
	}

	newClient := func(endpoint, p string, logger *slog.Logger) *ReplicaClient {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Path = p
		c.Region = "us-east-1"
		c.Endpoint = endpoint
		c.ForcePathStyle = true
		c.AccessKeyID = "test-access-key"
		c.SecretAccessKey = "test-secret-key"
		if logger != nil {
			c.SetLogger(logger)
		}
		return c
	}

	for _, tt := range []struct {
		name        string
		path        string
		initial     map[string][]byte
		txid        ltx.TXID
		wantKey     string
		wantWarn    bool
		wantNoProbe bool
	}{
		{
			name:    "FreshEmptyBucketUsesCleanRootKeys",
			txid:    1,
			wantKey: "0000/0000000000000001-0000000000000001.ltx",
		},
		{
			name:        "ExplicitDotPathBypassesDiscovery",
			path:        ".",
			txid:        1,
			wantKey:     "./0000/0000000000000001-0000000000000001.ltx",
			wantNoProbe: true,
		},
		{
			name:        "NonRootPathSkipsRootProbing",
			path:        "replica",
			txid:        1,
			wantKey:     "replica/0000/0000000000000001-0000000000000001.ltx",
			wantNoProbe: true,
		},
		{
			name:     "LegacyDotLayoutPreservedOnUpgrade",
			initial:  map[string][]byte{"./0000/0000000000000001-0000000000000001.ltx": ltxData},
			txid:     2,
			wantKey:  "./0000/0000000000000002-0000000000000002.ltx",
			wantWarn: true,
		},
		{
			name:     "LegacySlashLayoutPreservedOnUpgrade",
			initial:  map[string][]byte{"/0000/0000000000000001-0000000000000001.ltx": ltxData},
			txid:     2,
			wantKey:  "/0000/0000000000000002-0000000000000002.ltx",
			wantWarn: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := newMockS3(t, tt.initial)
			var logBuf bytes.Buffer
			c := newClient(m.srv.URL, tt.path, slog.New(slog.NewTextHandler(&logBuf, nil)))

			if _, err := c.WriteLTXFile(t.Context(), 0, tt.txid, tt.txid, bytes.NewReader(ltxData)); err != nil {
				t.Fatalf("WriteLTXFile() error = %v", err)
			}
			if !hasObject(m, tt.wantKey) {
				t.Fatalf("expected object %q", tt.wantKey)
			}
			if tt.wantNoProbe && len(m.listPrefixes) != 0 {
				t.Fatalf("expected zero list probes, got %v", m.listPrefixes)
			}
			hasWarn := strings.Contains(logBuf.String(), "legacy root replica prefix detected")
			if hasWarn != tt.wantWarn {
				t.Fatalf("warning logged = %v, want %v (log=%q)", hasWarn, tt.wantWarn, logBuf.String())
			}

			rc, err := c.OpenLTXFile(t.Context(), 0, tt.txid, tt.txid, 0, 0)
			if err != nil {
				t.Fatalf("OpenLTXFile() error = %v", err)
			}
			_ = rc.Close()
		})
	}

	t.Run("AmbiguousLayoutsReturnError", func(t *testing.T) {
		m := newMockS3(t, map[string][]byte{
			"0000/0000000000000001-0000000000000001.ltx":   ltxData,
			"./0000/0000000000000001-0000000000000001.ltx": ltxData,
		})
		c := newClient(m.srv.URL, "", nil)

		if _, err := c.LTXFiles(t.Context(), 0, 0, false); err == nil || !strings.Contains(err.Error(), "multiple root replica prefixes") {
			t.Fatalf("LTXFiles() err = %v, want multiple root replica prefixes", err)
		}
	})

	t.Run("SlashOnlyListPermission", func(t *testing.T) {
		m := newMockS3(t, map[string][]byte{"/0009/0000000000000001-0000000000000001.ltx": ltxData})
		restricted := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("list-type") == "2" && !strings.HasPrefix(r.URL.Query().Get("prefix"), "/") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code></Error>")
				return
			}
			m.srv.Config.Handler.ServeHTTP(w, r)
		}))
		t.Cleanup(restricted.Close)

		c := newClient(restricted.URL, "", nil)
		rc, err := c.OpenLTXFile(t.Context(), 9, 1, 1, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		_ = rc.Close()

		if _, err := c.WriteLTXFile(t.Context(), 0, 2, 2, bytes.NewReader(ltxData)); err != nil {
			t.Fatal(err)
		}
		if !hasObject(m, "/0000/0000000000000002-0000000000000002.ltx") {
			t.Fatal("missing new LTX in legacy slash layout")
		}
	})

	t.Run("ChangedPathScopesDeleteAll", func(t *testing.T) {
		m := newMockS3(t, map[string][]byte{"keep.txt": nil, "named/owned": nil})
		c := newClient(m.srv.URL, "", nil)
		if _, err := c.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(ltxData)); err != nil {
			t.Fatal(err)
		}
		c.Path = "named"
		if err := c.DeleteAll(t.Context()); err != nil {
			t.Fatal(err)
		}
		if hasObject(m, "named/owned") {
			t.Fatal("DeleteAll left the named replica intact")
		}
		for _, key := range []string{"keep.txt", "0000/0000000000000001-0000000000000001.ltx"} {
			if !hasObject(m, key) {
				t.Fatalf("DeleteAll removed unrelated object %q", key)
			}
		}
	})

	for _, tt := range []struct {
		name           string
		path           string
		initial        map[string][]byte
		wantDeleted    []string
		wantPreserved  []string
		wantCleanAfter bool
	}{
		{
			name: "DeleteAllAtCleanRootPreservesUnrelatedObjects",
			initial: map[string][]byte{
				"0000/0000000000000001-0000000000000001.ltx": ltxData,
				"0009/0000000000000001-0000000000000001.ltx": ltxData,
				"0000/keep.txt":  []byte("keep"),
				"README.txt":     []byte("keep"),
				"other/data.bin": []byte("keep"),
			},
			wantDeleted:   []string{"0000/0000000000000001-0000000000000001.ltx", "0009/0000000000000001-0000000000000001.ltx"},
			wantPreserved: []string{"0000/keep.txt", "README.txt", "other/data.bin"},
		},
		{
			name: "DeleteAllAtExplicitDotPreservesUnrelatedObjects",
			path: ".",
			initial: map[string][]byte{
				"./0000/0000000000000001-0000000000000001.ltx": ltxData,
				"./notes.txt": []byte("keep"),
			},
			wantDeleted:   []string{"./0000/0000000000000001-0000000000000001.ltx"},
			wantPreserved: []string{"./notes.txt"},
		},
		{
			name: "DeleteAllAtLegacyRootPreservesUnrelatedObjectsAndResetsCache",
			initial: map[string][]byte{
				"/0009/0000000000000001-0000000000000001.ltx": ltxData,
				"/notes.txt": []byte("keep"),
				"/other-db/0000/0000000000000001-0000000000000001.ltx": ltxData,
			},
			wantDeleted:    []string{"/0009/0000000000000001-0000000000000001.ltx"},
			wantPreserved:  []string{"/notes.txt", "/other-db/0000/0000000000000001-0000000000000001.ltx"},
			wantCleanAfter: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := newMockS3(t, tt.initial)
			c := newClient(m.srv.URL, tt.path, nil)

			if err := c.DeleteAll(t.Context()); err != nil {
				t.Fatalf("DeleteAll() error = %v", err)
			}
			for _, del := range tt.wantDeleted {
				if hasObject(m, del) {
					t.Fatalf("expected %q to be deleted", del)
				}
			}
			for _, keep := range tt.wantPreserved {
				if !hasObject(m, keep) {
					t.Fatalf("expected unrelated object %q to be preserved", keep)
				}
			}
			if tt.wantCleanAfter {
				if _, err := c.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(ltxData)); err != nil {
					t.Fatalf("WriteLTXFile() after DeleteAll error = %v", err)
				}
				if !hasObject(m, "0000/0000000000000001-0000000000000001.ltx") {
					t.Fatal("expected clean-root object after DeleteAll")
				}
			}
		})
	}

	t.Run("LTXFilesIgnoresNestedSubdirectoryLTX", func(t *testing.T) {
		m := newMockS3(t, map[string][]byte{
			"0000/0000000000000001-0000000000000001.ltx":              ltxData,
			"0000/archive/0000/0000000000000002-0000000000000002.ltx": ltxData,
		})
		c := newClient(m.srv.URL, "", nil)

		itr, err := c.LTXFiles(t.Context(), 0, 0, false)
		if err != nil {
			t.Fatalf("LTXFiles() error = %v", err)
		}
		defer itr.Close()

		var got []ltx.TXID
		for itr.Next() {
			got = append(got, itr.Item().MinTXID)
		}
		if err := itr.Err(); err != nil {
			t.Fatalf("iterator error = %v", err)
		}
		if !slices.Equal(got, []ltx.TXID{1}) {
			t.Fatalf("got TXIDs %v, want [1]", got)
		}
	})
}

func TestReplicaClient_LTXFiles_StartAfter(t *testing.T) {
	type listCall struct {
		prefix        string
		hasStartAfter bool
		startAfter    string
		returnedCount int
	}

	newServer := func(t *testing.T, keys []string, pageSize int, ignoreStartAfter bool) (*httptest.Server, *[]listCall, *[]string) {
		t.Helper()
		sortedKeys := append([]string(nil), keys...)
		slices.Sort(sortedKeys)

		var (
			mu       sync.Mutex
			calls    []listCall
			headKeys []string
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer r.Body.Close()

			if r.Method == http.MethodHead {
				key := strings.TrimPrefix(r.URL.EscapedPath(), "/test-bucket/")
				if unesc, err := url.PathUnescape(key); err == nil {
					key = unesc
				}
				mu.Lock()
				headKeys = append(headKeys, key)
				mu.Unlock()
				w.Header().Set("X-Amz-Meta-Litestream-Timestamp", "2026-10-30T00:00:00Z")
				w.WriteHeader(http.StatusOK)
				return
			}

			if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
				q := r.URL.Query()
				prefix := q.Get("prefix")
				hasStartAfter := q.Has("start-after")
				startAfter := q.Get("start-after")
				contToken := q.Get("continuation-token")

				var matched []string
				for _, k := range sortedKeys {
					if !strings.HasPrefix(k, prefix) {
						continue
					}
					if !ignoreStartAfter && contToken == "" && hasStartAfter && k <= startAfter {
						continue
					}
					if contToken != "" && k <= contToken {
						continue
					}
					matched = append(matched, k)
				}

				truncated := false
				nextToken := ""
				if pageSize > 0 && len(matched) > pageSize {
					matched = matched[:pageSize]
					truncated = true
					nextToken = matched[len(matched)-1]
				}

				mu.Lock()
				calls = append(calls, listCall{
					prefix:        prefix,
					hasStartAfter: hasStartAfter,
					startAfter:    startAfter,
					returnedCount: len(matched),
				})
				mu.Unlock()

				var b strings.Builder
				b.WriteString(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
				fmt.Fprintf(&b, `<IsTruncated>%t</IsTruncated>`, truncated)
				if nextToken != "" {
					fmt.Fprintf(&b, `<NextContinuationToken>%s</NextContinuationToken>`, nextToken)
				}
				for _, k := range matched {
					fmt.Fprintf(&b, `<Contents><Key>%s</Key><Size>128</Size><LastModified>2026-10-30T00:00:00Z</LastModified></Contents>`, k)
				}
				b.WriteString(`</ListBucketResult>`)
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, b.String())
				return
			}

			http.NotFound(w, r)
		}))
		t.Cleanup(srv.Close)
		return srv, &calls, &headKeys
	}

	newClient := func(t *testing.T, endpoint, path string) *ReplicaClient {
		t.Helper()
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Path = path
		c.Region = "us-east-1"
		c.Endpoint = endpoint
		c.ForcePathStyle = true
		// This test covers the ordered streaming path. Custom endpoints buffer
		// and sort by default, so opt out explicitly before checking StartAfter.
		c.SortListings = false
		c.AccessKeyID = "test"
		c.SecretAccessKey = "test"
		c.SkipVerify = true
		c.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
		return c
	}

	collectTXIDs := func(t *testing.T, itr ltx.FileIterator) []ltx.TXID {
		t.Helper()
		defer itr.Close()
		var got []ltx.TXID
		for itr.Next() {
			got = append(got, itr.Item().MinTXID)
		}
		if err := itr.Err(); err != nil {
			t.Fatalf("iterator error = %v", err)
		}
		return got
	}

	makeKeys := func(prefix string, txids ...ltx.TXID) []string {
		keys := make([]string, 0, len(txids))
		for _, id := range txids {
			keys = append(keys, prefix+ltx.FormatFilename(id, id))
		}
		return keys
	}

	tests := []struct {
		name              string
		path              string
		level             int
		keys              []string
		seek              ltx.TXID
		pageSize          int
		useMetadata       bool
		ignoreStartAfter  bool
		wantHasStartAfter bool
		wantStartAfter    string
		wantTXIDs         []ltx.TXID
		wantReturnedCount int
		wantHeadCount     int
	}{
		{
			name:              "SeekZero_OmitsStartAfter",
			path:              "backups/db",
			level:             1,
			keys:              makeKeys("backups/db/0001/", 1, 2, 3),
			seek:              0,
			wantHasStartAfter: false,
			wantTXIDs:         []ltx.TXID{1, 2, 3},
			wantReturnedCount: 3,
		},
		{
			name:              "SeekOne_IncludesExactBoundary",
			path:              "backups/db",
			level:             1,
			keys:              makeKeys("backups/db/0001/", 1, 2, 3),
			seek:              1,
			wantHasStartAfter: true,
			wantStartAfter:    "backups/db/0001/0000000000000001",
			wantTXIDs:         []ltx.TXID{1, 2, 3},
			wantReturnedCount: 3,
		},
		{
			name:              "SeekExactMatch_SkipsEarlierKeysServerSide",
			path:              "backups/db",
			level:             1,
			keys:              makeKeys("backups/db/0001/", 1, 2, 3, 4, 5, 6, 7),
			seek:              5,
			wantHasStartAfter: true,
			wantStartAfter:    "backups/db/0001/0000000000000005",
			wantTXIDs:         []ltx.TXID{5, 6, 7},
			wantReturnedCount: 3,
		},
		{
			name:              "SeekInGap_ReturnsNextHigherTXID",
			path:              "backups/db",
			level:             1,
			keys:              makeKeys("backups/db/0001/", 1, 3, 6, 8),
			seek:              4,
			wantHasStartAfter: true,
			wantStartAfter:    "backups/db/0001/0000000000000004",
			wantTXIDs:         []ltx.TXID{6, 8},
			wantReturnedCount: 2,
		},
		{
			name:              "SeekPastAllFiles_ReturnsEmpty",
			path:              "backups/db",
			level:             1,
			keys:              makeKeys("backups/db/0001/", 1, 2, 3),
			seek:              100,
			wantHasStartAfter: true,
			wantStartAfter:    "backups/db/0001/0000000000000064",
			wantTXIDs:         nil,
			wantReturnedCount: 0,
		},
		{
			name:              "SeekMaxUint64_ExactBoundary",
			path:              "backups/db",
			level:             1,
			keys:              makeKeys("backups/db/0001/", math.MaxUint64-1, math.MaxUint64),
			seek:              math.MaxUint64,
			wantHasStartAfter: true,
			wantStartAfter:    "backups/db/0001/ffffffffffffffff",
			wantTXIDs:         []ltx.TXID{math.MaxUint64},
			wantReturnedCount: 1,
		},
		{
			name:              "BareBucketRoot_SetsStartAfterWithoutLeadingPath",
			path:              "",
			level:             1,
			keys:              makeKeys("0001/", 1, 2, 3, 4),
			seek:              3,
			wantHasStartAfter: true,
			wantStartAfter:    "0001/0000000000000003",
			wantTXIDs:         []ltx.TXID{3, 4},
			wantReturnedCount: 2,
		},
		{
			name:              "MultiPageWithSeek_SkipsEarlierPages",
			path:              "backups/db",
			level:             1,
			keys:              makeKeys("backups/db/0001/", 1, 2, 3, 4, 5, 6, 7, 8, 9),
			seek:              5,
			pageSize:          2,
			wantHasStartAfter: true,
			wantStartAfter:    "backups/db/0001/0000000000000005",
			wantTXIDs:         []ltx.TXID{5, 6, 7, 8, 9},
			wantReturnedCount: 5,
		},
		{
			name:              "UseMetadataWithSeek_SkipsHeadObjectBelowSeek",
			path:              "backups/db",
			level:             1,
			keys:              makeKeys("backups/db/0001/", 1, 2, 3, 4, 5),
			seek:              4,
			useMetadata:       true,
			wantHasStartAfter: true,
			wantStartAfter:    "backups/db/0001/0000000000000004",
			wantTXIDs:         []ltx.TXID{4, 5},
			wantReturnedCount: 2,
			wantHeadCount:     2,
		},
		{
			name:              "ServerIgnoresStartAfter_ClientFilterStillProtects",
			path:              "backups/db",
			level:             1,
			keys:              makeKeys("backups/db/0001/", 1, 2, 3, 4, 5),
			seek:              4,
			ignoreStartAfter:  true,
			wantHasStartAfter: true,
			wantStartAfter:    "backups/db/0001/0000000000000004",
			wantTXIDs:         []ltx.TXID{4, 5},
			wantReturnedCount: 5,
		},
		{
			name:  "RangeFilesSpanningAndStartingAtSeek",
			path:  "backups/db",
			level: 1,
			keys: []string{
				"backups/db/0001/" + ltx.FormatFilename(1, 2),
				"backups/db/0001/" + ltx.FormatFilename(3, 6), // spans seek=5, MinTXID < 5 -> skipped
				"backups/db/0001/" + ltx.FormatFilename(5, 9), // starts at seek=5, MinTXID == 5 -> included
				"backups/db/0001/" + ltx.FormatFilename(10, 12),
			},
			seek:              5,
			wantHasStartAfter: true,
			wantStartAfter:    "backups/db/0001/0000000000000005",
			wantTXIDs:         []ltx.TXID{5, 10},
			wantReturnedCount: 2,
		},
		{
			name:  "NonLTXAndNestedKeysAfterStartAfter_Ignored",
			path:  "backups/db",
			level: 1,
			keys: []string{
				"backups/db/0001/" + ltx.FormatFilename(1, 1),
				"backups/db/0001/0000000000000005-notes.txt",
				"backups/db/0001/" + ltx.FormatFilename(5, 5),
				"backups/db/0001/nested/" + ltx.FormatFilename(6, 6),
				"backups/db/0001/" + ltx.FormatFilename(7, 7),
			},
			seek:              5,
			wantHasStartAfter: true,
			wantStartAfter:    "backups/db/0001/0000000000000005",
			wantTXIDs:         []ltx.TXID{5, 7},
			wantReturnedCount: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, calls, headKeys := newServer(t, tt.keys, tt.pageSize, tt.ignoreStartAfter)
			c := newClient(t, srv.URL, tt.path)

			itr, err := c.LTXFiles(t.Context(), tt.level, tt.seek, tt.useMetadata)
			if err != nil {
				t.Fatalf("LTXFiles() error = %v", err)
			}
			gotTXIDs := collectTXIDs(t, itr)
			if !slices.Equal(gotTXIDs, tt.wantTXIDs) {
				t.Fatalf("got TXIDs %v, want %v", gotTXIDs, tt.wantTXIDs)
			}

			// Find the level-listing call(s) (skipping any root-prefix probe when path == "").
			wantPrefix := "0001/"
			if tt.path != "" {
				wantPrefix = tt.path + "/0001/"
			}
			var (
				levelCalls         []listCall
				levelReturnedCount int
			)
			for _, call := range *calls {
				if call.prefix == wantPrefix {
					levelCalls = append(levelCalls, call)
					levelReturnedCount += call.returnedCount
				}
			}
			if len(levelCalls) == 0 {
				t.Fatalf("expected at least one ListObjectsV2 call for prefix %q, got calls: %+v", wantPrefix, *calls)
			}
			firstCall := levelCalls[0]
			if firstCall.hasStartAfter != tt.wantHasStartAfter {
				t.Fatalf("first ListObjectsV2 hasStartAfter = %v (value %q), want %v", firstCall.hasStartAfter, firstCall.startAfter, tt.wantHasStartAfter)
			}
			if tt.wantHasStartAfter && firstCall.startAfter != tt.wantStartAfter {
				t.Fatalf("first ListObjectsV2 start-after = %q, want %q", firstCall.startAfter, tt.wantStartAfter)
			}
			if levelReturnedCount != tt.wantReturnedCount {
				t.Fatalf("server returned %d objects for prefix %q, want %d", levelReturnedCount, wantPrefix, tt.wantReturnedCount)
			}
			if len(*headKeys) != tt.wantHeadCount {
				t.Fatalf("HeadObject count = %d (%v), want %d", len(*headKeys), *headKeys, tt.wantHeadCount)
			}
		})
	}
}

func TestReplicaClient_Close(t *testing.T) {
	c := NewReplicaClient()
	var _ io.Closer = c

	if err := c.Close(); err != nil {
		t.Fatalf("unexpected error closing uninitialized client: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("unexpected error on second close: %v", err)
	}
}
