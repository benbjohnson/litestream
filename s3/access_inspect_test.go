package s3

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func isolateS3InspectEnv(t *testing.T) {
	t.Helper()
	for _, env := range os.Environ() {
		name, _, _ := strings.Cut(env, "=")
		if strings.HasPrefix(name, "AWS_") {
			t.Setenv(name, "")
		}
	}
	t.Setenv("AWS_ACCESS_KEY_ID", "test-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

func TestReplicaClient_CheckBucketListAccess(t *testing.T) {
	t.Run("SucceedsWithMaxKeysOnePrefixAndRegion", func(t *testing.T) {
		isolateS3InspectEnv(t)

		var gotListType, gotMaxKeys, gotPrefix, gotAuth string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotListType = r.URL.Query().Get("list-type")
			gotMaxKeys = r.URL.Query().Get("max-keys")
			gotPrefix = r.URL.Query().Get("prefix")
			gotAuth = r.Header.Get("Authorization")
			w.Header().Set("Content-Type", "application/xml")
			w.Header().Set("X-Amz-Bucket-Region", "eu-west-1")
			fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test-bucket</Name><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		client := NewReplicaClient()
		client.Bucket = "test-bucket"
		client.Path = "backups/app"
		client.ForcePathStyle = true

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		res := client.CheckBucketListAccess(ctx, "eu-west-1")
		if !res.OK || res.Err != nil {
			t.Fatalf("CheckBucketListAccess() = %+v, want OK", res)
		}
		if res.Region != "eu-west-1" {
			t.Errorf("res.Region = %q, want eu-west-1", res.Region)
		}
		if res.BucketRegion != "eu-west-1" {
			t.Errorf("res.BucketRegion = %q, want eu-west-1", res.BucketRegion)
		}
		if gotListType != "2" || gotMaxKeys != "1" {
			t.Errorf("query list-type=%q max-keys=%q, want 2 and 1", gotListType, gotMaxKeys)
		}
		if gotPrefix != "backups/app/" {
			t.Errorf("query prefix=%q, want backups/app/", gotPrefix)
		}
		if !strings.Contains(gotAuth, "/eu-west-1/s3/aws4_request") {
			t.Errorf("Authorization = %q, want eu-west-1 signing scope", gotAuth)
		}
	})

	t.Run("EmptyPathOmitsPrefix", func(t *testing.T) {
		isolateS3InspectEnv(t)

		var hasPrefix bool
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hasPrefix = r.URL.Query().Has("prefix")
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test-bucket</Name><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		client := NewReplicaClient()
		client.Bucket = "test-bucket"
		client.ForcePathStyle = true

		res := client.CheckBucketListAccess(t.Context(), "us-west-2")
		if !res.OK {
			t.Fatalf("CheckBucketListAccess() = %+v, want OK", res)
		}
		if hasPrefix {
			t.Errorf("expected no prefix query param when client.Path is empty")
		}
	})

	t.Run("ErrorClassification", func(t *testing.T) {
		for _, tc := range []struct {
			name             string
			statusCode       int
			xmlCode          string
			bucketRegionHdr  string
			wantCode         string
			wantHTTPStatus   int
			wantBucketRegion string
			wantFormatted    string
		}{
			{
				name:           "AccessDenied403",
				statusCode:     http.StatusForbidden,
				xmlCode:        "AccessDenied",
				wantCode:       "AccessDenied",
				wantHTTPStatus: http.StatusForbidden,
				wantFormatted:  "AccessDenied (HTTP 403)",
			},
			{
				name:           "NoSuchBucket404",
				statusCode:     http.StatusNotFound,
				xmlCode:        "NoSuchBucket",
				wantCode:       "NoSuchBucket",
				wantHTTPStatus: http.StatusNotFound,
				wantFormatted:  "NoSuchBucket (HTTP 404)",
			},
			{
				name:             "PermanentRedirect301WithBucketRegion",
				statusCode:       http.StatusMovedPermanently,
				xmlCode:          "PermanentRedirect",
				bucketRegionHdr:  "ap-southeast-2",
				wantCode:         "PermanentRedirect",
				wantHTTPStatus:   http.StatusMovedPermanently,
				wantBucketRegion: "ap-southeast-2",
				wantFormatted:    "PermanentRedirect (HTTP 301)",
			},
			{
				name:           "IncorrectEndpoint400",
				statusCode:     http.StatusBadRequest,
				xmlCode:        "IncorrectEndpoint",
				wantCode:       "IncorrectEndpoint",
				wantHTTPStatus: http.StatusBadRequest,
				wantFormatted:  "IncorrectEndpoint (HTTP 400)",
			},
			{
				name:             "InvalidBucketRegionHeaderIgnored",
				statusCode:       http.StatusMovedPermanently,
				xmlCode:          "PermanentRedirect",
				bucketRegionHdr:  "not a region",
				wantCode:         "PermanentRedirect",
				wantHTTPStatus:   http.StatusMovedPermanently,
				wantBucketRegion: "",
				wantFormatted:    "PermanentRedirect (HTTP 301)",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				isolateS3InspectEnv(t)

				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if tc.bucketRegionHdr != "" {
						w.Header().Set("X-Amz-Bucket-Region", tc.bucketRegionHdr)
					}
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(tc.statusCode)
					fmt.Fprintf(w, `<Error><Code>%s</Code><Message>error message</Message></Error>`, tc.xmlCode)
				}))
				defer server.Close()
				t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

				client := NewReplicaClient()
				client.Bucket = "test-bucket"
				client.ForcePathStyle = true

				res := client.CheckBucketListAccess(t.Context(), "us-east-1")
				if res.OK || res.Err == nil {
					t.Fatalf("CheckBucketListAccess() = %+v, want error", res)
				}
				if res.ErrorCode != tc.wantCode {
					t.Errorf("ErrorCode = %q, want %q", res.ErrorCode, tc.wantCode)
				}
				if res.HTTPStatus != tc.wantHTTPStatus {
					t.Errorf("HTTPStatus = %d, want %d", res.HTTPStatus, tc.wantHTTPStatus)
				}
				if res.BucketRegion != tc.wantBucketRegion {
					t.Errorf("BucketRegion = %q, want %q", res.BucketRegion, tc.wantBucketRegion)
				}
				if got := FormatAccessError(res); got != tc.wantFormatted {
					t.Errorf("FormatAccessError() = %q, want %q", got, tc.wantFormatted)
				}
			})
		}
	})

	t.Run("RequiresBucketName", func(t *testing.T) {
		client := NewReplicaClient()
		res := client.CheckBucketListAccess(t.Context(), "us-east-1")
		if res.OK || res.Err == nil {
			t.Fatalf("CheckBucketListAccess() = %+v, want error for empty bucket", res)
		}
	})
}

func TestIsAccessDeniedError(t *testing.T) {
	if IsAccessDeniedError(nil) {
		t.Error("IsAccessDeniedError(nil) = true, want false")
	}
	if IsAccessDeniedError(errors.New("plain error")) {
		t.Error("IsAccessDeniedError(plain) = true, want false")
	}

	for _, tc := range []struct {
		name       string
		statusCode int
		body       string
		want       bool
	}{
		{
			name:       "AccessDeniedXML",
			statusCode: http.StatusForbidden,
			body:       `<Error><Code>AccessDenied</Code><Message>SCP denied</Message></Error>`,
			want:       true,
		},
		{
			name:       "InvalidAccessKeyIdNotAccessDenied",
			statusCode: http.StatusForbidden,
			body:       `<Error><Code>InvalidAccessKeyId</Code><Message>bad key</Message></Error>`,
			want:       false,
		},
		{
			name:       "NoSuchBucket404",
			statusCode: http.StatusNotFound,
			body:       `<Error><Code>NoSuchBucket</Code><Message>missing</Message></Error>`,
			want:       false,
		},
		{
			name:       "Plain403WithoutXML",
			statusCode: http.StatusForbidden,
			body:       ``,
			want:       true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateS3InspectEnv(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.body != "" {
					w.Header().Set("Content-Type", "application/xml")
				}
				w.WriteHeader(tc.statusCode)
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

			client := NewReplicaClient()
			client.Bucket = "test-bucket"
			client.ForcePathStyle = true

			_, err := client.LookupBucketRegion(t.Context())
			if err == nil {
				t.Fatal("expected error from LookupBucketRegion")
			}
			if got := IsAccessDeniedError(err); got != tc.want {
				t.Errorf("IsAccessDeniedError(%v) = %v, want %v", err, got, tc.want)
			}
		})
	}
}

func TestReplicaClient_AssumeRoleUsesSelectedRegionForSTSAndS3(t *testing.T) {
	isolateS3InspectEnv(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	t.Setenv("AWS_REGION", "")

	dir := t.TempDir()
	configPath := filepath.Join(dir, "config")
	credsPath := filepath.Join(dir, "credentials")
	awsConfig := `[profile base]
region = us-east-1

[profile role-prod]
source_profile = base
role_arn = arn:aws:iam::123456789012:role/litestream-test
region = us-east-1
`
	awsCreds := `[base]
aws_access_key_id = base-key
aws_secret_access_key = base-secret
`
	if err := os.WriteFile(configPath, []byte(awsConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(credsPath, []byte(awsCreds), 0o600); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var stsAuths, s3Auths []string

	stsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		mu.Lock()
		stsAuths = append(stsAuths, auth)
		mu.Unlock()
		if !strings.Contains(auth, "/eu-west-1/sts/aws4_request") {
			w.Header().Set("Content-Type", "text/xml")
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><Error><Code>AccessDenied</Code><Message>STS denied outside eu-west-1</Message></Error></ErrorResponse>`)
			return
		}
		w.Header().Set("Content-Type", "text/xml")
		fmt.Fprint(w, `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <AssumeRoleResult>
    <Credentials>
      <AccessKeyId>ASIAEXAMPLEKEY</AccessKeyId>
      <SecretAccessKey>assumed-secret</SecretAccessKey>
      <SessionToken>assumed-token</SessionToken>
      <Expiration>2099-01-01T00:00:00Z</Expiration>
    </Credentials>
  </AssumeRoleResult>
</AssumeRoleResponse>`)
	}))
	defer stsServer.Close()

	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		mu.Lock()
		s3Auths = append(s3Auths, auth)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		if r.URL.Query().Has("location") {
			fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
			return
		}
		fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>role-bucket</Name><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`)
	}))
	defer s3Server.Close()

	t.Setenv("AWS_CONFIG_FILE", configPath)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", credsPath)
	t.Setenv("AWS_PROFILE", "role-prod")
	t.Setenv("AWS_ENDPOINT_URL_STS", stsServer.URL)
	t.Setenv("AWS_ENDPOINT_URL_S3", s3Server.URL)

	client := NewReplicaClient()
	client.Bucket = "role-bucket"
	client.Region = "eu-west-1"
	client.ForcePathStyle = true

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Both LookupBucketRegion and CheckBucketListAccess must sign STS and S3 in eu-west-1.
	gotRegion, err := client.LookupBucketRegion(ctx)
	if err != nil {
		t.Fatalf("LookupBucketRegion(): %v", err)
	}
	if gotRegion != "eu-west-1" {
		t.Errorf("LookupBucketRegion() = %q, want eu-west-1", gotRegion)
	}

	res := client.CheckBucketListAccess(ctx, "eu-west-1")
	if !res.OK || res.Err != nil {
		t.Fatalf("CheckBucketListAccess() = %+v, want OK", res)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(stsAuths) < 2 {
		t.Fatalf("expected at least 2 STS AssumeRole requests, got %d", len(stsAuths))
	}
	for i, auth := range stsAuths {
		if !strings.Contains(auth, "/eu-west-1/sts/aws4_request") {
			t.Errorf("stsAuths[%d] = %q, want /eu-west-1/sts/aws4_request", i, auth)
		}
	}
	if len(s3Auths) < 2 {
		t.Fatalf("expected at least 2 S3 requests, got %d", len(s3Auths))
	}
	for i, auth := range s3Auths {
		if !strings.Contains(auth, "/eu-west-1/s3/aws4_request") {
			t.Errorf("s3Auths[%d] = %q, want /eu-west-1/s3/aws4_request", i, auth)
		}
	}
}
