package s3

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestResolveSDKRegion(t *testing.T) {
	for _, env := range os.Environ() {
		name, _, _ := strings.Cut(env, "=")
		if strings.HasPrefix(name, "AWS_") {
			t.Setenv(name, "")
		}
	}
	dir := t.TempDir()
	emptyConfig := filepath.Join(dir, "empty")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	defaultConfig := filepath.Join(dir, "default")
	if err := os.WriteFile(defaultConfig, []byte("[default]\nregion = us-west-2\n[profile ops]\nregion = ap-northeast-1\n[profile alt]\nregion = ca-central-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))

	for _, tt := range []struct {
		name              string
		configFile        string
		awsRegion         string
		awsDefaultRegion  string
		profile           string
		awsDefaultProfile string
		wantRegion        string
		wantSource        string
	}{
		{name: "None", configFile: emptyConfig},
		{name: "AWSRegion", configFile: defaultConfig, awsRegion: "eu-west-1", awsDefaultRegion: "us-east-2", wantRegion: "eu-west-1", wantSource: "AWS_REGION"},
		{name: "AWSDefaultRegion", configFile: defaultConfig, awsDefaultRegion: "us-east-2", wantRegion: "us-east-2", wantSource: "AWS_DEFAULT_REGION"},
		{name: "DefaultProfile", configFile: defaultConfig, wantRegion: "us-west-2", wantSource: "aws-profile:default"},
		{name: "NamedProfile", configFile: defaultConfig, profile: "ops", awsDefaultProfile: "alt", wantRegion: "ap-northeast-1", wantSource: "aws-profile:ops"},
		{name: "AWSDefaultProfile", configFile: defaultConfig, awsDefaultProfile: "alt", wantRegion: "ca-central-1", wantSource: "aws-profile:alt"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("AWS_CONFIG_FILE", tt.configFile)
			t.Setenv("AWS_REGION", tt.awsRegion)
			t.Setenv("AWS_DEFAULT_REGION", tt.awsDefaultRegion)
			t.Setenv("AWS_PROFILE", tt.profile)
			t.Setenv("AWS_DEFAULT_PROFILE", tt.awsDefaultProfile)

			region, source, err := ResolveSDKRegion(t.Context())
			if err != nil {
				t.Fatalf("ResolveSDKRegion(): %v", err)
			}
			if region != tt.wantRegion || source != tt.wantSource {
				t.Errorf("ResolveSDKRegion() = (%q, %q), want (%q, %q)", region, source, tt.wantRegion, tt.wantSource)
			}
		})
	}
}

func TestReplicaClient_LookupBucketRegion(t *testing.T) {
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

	for _, tt := range []struct {
		name       string
		constraint string
		wantRegion string
		wantErr    bool
	}{
		{name: "ExplicitRegion", constraint: "eu-west-1", wantRegion: "eu-west-1"},
		{name: "EmptyMeansUSEast1", constraint: "", wantRegion: "us-east-1"},
		{name: "LegacyEUMapsToEUWest1", constraint: "EU", wantRegion: "eu-west-1"},
		{name: "InvalidConstraintRejected", constraint: "not a region", wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !r.URL.Query().Has("location") {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/xml")
				fmt.Fprintf(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">%s</LocationConstraint>`, tt.constraint)
			}))
			defer server.Close()
			t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

			client := NewReplicaClient()
			client.Bucket = "test-bucket"
			client.ForcePathStyle = true

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			got, err := client.LookupBucketRegion(ctx)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("LookupBucketRegion() = %q, want error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("LookupBucketRegion(): %v", err)
			}
			if got != tt.wantRegion {
				t.Errorf("LookupBucketRegion() = %q, want %q", got, tt.wantRegion)
			}
		})
	}

	t.Run("HonorsForcePathStyleWithHostnameEndpoint", func(t *testing.T) {
		var gotHost, gotPath string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotHost = r.Host
			gotPath = r.URL.Path
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
		}))
		defer server.Close()
		localhostURL := strings.Replace(server.URL, "127.0.0.1", "localhost", 1)
		t.Setenv("AWS_ENDPOINT_URL_S3", localhostURL)

		client := NewReplicaClient()
		client.Bucket = "my-bucket"
		client.ForcePathStyle = true

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		got, err := client.LookupBucketRegion(ctx)
		if err != nil {
			t.Fatalf("LookupBucketRegion(): %v", err)
		}
		if got != "eu-west-1" {
			t.Errorf("LookupBucketRegion() = %q, want eu-west-1", got)
		}
		if !strings.HasPrefix(gotHost, "localhost:") || gotPath != "/my-bucket" {
			t.Errorf("request targeted host=%q path=%q, want host=localhost:<port> path=/my-bucket", gotHost, gotPath)
		}
	})

	t.Run("UsesConfiguredOrSDKRegionInsteadOfForcingUSEast1", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			clientRegion   string
			envRegion      string
			wantSignRegion string
			responseRegion string
		}{
			{name: "ExplicitGovCloudRegion", clientRegion: "us-gov-west-1", envRegion: "", wantSignRegion: "us-gov-west-1", responseRegion: "us-gov-west-1"},
			{name: "AmbientChinaRegion", clientRegion: "", envRegion: "cn-north-1", wantSignRegion: "cn-north-1", responseRegion: "cn-north-1"},
			{name: "ExplicitOverridesAmbient", clientRegion: "eu-west-1", envRegion: "us-east-1", wantSignRegion: "eu-west-1", responseRegion: "eu-west-1"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var gotAuth string
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					gotAuth = r.Header.Get("Authorization")
					if strings.Contains(gotAuth, "/us-east-1/s3/aws4_request") {
						w.WriteHeader(http.StatusForbidden)
						fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>us-east-1 denied by SCP</Message></Error>`)
						return
					}
					w.Header().Set("Content-Type", "application/xml")
					fmt.Fprintf(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">%s</LocationConstraint>`, tc.responseRegion)
				}))
				defer server.Close()
				t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
				t.Setenv("AWS_REGION", tc.envRegion)

				client := NewReplicaClient()
				client.Bucket = "partition-bucket"
				client.Region = tc.clientRegion
				client.ForcePathStyle = true

				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				got, err := client.LookupBucketRegion(ctx)
				if err != nil {
					t.Fatalf("LookupBucketRegion(): %v (auth=%q)", err, gotAuth)
				}
				if got != tc.responseRegion {
					t.Errorf("LookupBucketRegion() = %q, want %q", got, tc.responseRegion)
				}
				if wantScope := "/" + tc.wantSignRegion + "/s3/aws4_request"; !strings.Contains(gotAuth, wantScope) {
					t.Errorf("Authorization = %q, want signing scope %q", gotAuth, wantScope)
				}
			})
		}
	})

	t.Run("HeadBucketFallbackOnGetBucketLocationDenied", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Query().Has("location") {
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>GetBucketLocation denied</Message></Error>`)
				return
			}
			if r.Method == http.MethodHead {
				w.Header().Set("X-Amz-Bucket-Region", "ap-southeast-2")
				w.WriteHeader(http.StatusMovedPermanently)
				return
			}
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
		t.Setenv("AWS_REGION", "eu-west-1")

		client := NewReplicaClient()
		client.Bucket = "cross-region-bucket"
		client.ForcePathStyle = true

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		got, err := client.LookupBucketRegion(ctx)
		if err != nil {
			t.Fatalf("LookupBucketRegion(): %v", err)
		}
		if got != "ap-southeast-2" {
			t.Errorf("LookupBucketRegion() = %q, want ap-southeast-2", got)
		}
	})

	t.Run("HeadBucketFallbackRejectsInvalidRegion", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				w.Header().Set("X-Amz-Bucket-Region", "not a valid region")
				w.WriteHeader(http.StatusMovedPermanently)
				return
			}
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
		t.Setenv("AWS_REGION", "eu-west-1")

		client := NewReplicaClient()
		client.Bucket = "bad-header-bucket"
		client.ForcePathStyle = true

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if got, err := client.LookupBucketRegion(ctx); err == nil {
			t.Fatalf("LookupBucketRegion() = %q, want error for invalid header region", got)
		}
	})
}

func TestReplicaClient_ResolveSDKRegion_StaticCredsBypassWebIdentity(t *testing.T) {
	for _, env := range os.Environ() {
		name, _, _ := strings.Cut(env, "=")
		if strings.HasPrefix(name, "AWS_") {
			t.Setenv(name, "")
		}
	}
	dir := t.TempDir()
	emptyConfig := filepath.Join(dir, "empty")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(dir, "web-identity-token")
	if err := os.WriteFile(tokenFile, []byte("dummy-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", emptyConfig)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_REGION", "us-west-2")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", tokenFile)

	// Without static credentials, AWS SDK fails because AWS_ROLE_ARN is unset.
	if _, _, err := ResolveSDKRegion(t.Context()); err == nil {
		t.Fatal("expected ResolveSDKRegion() without static creds to fail when AWS_WEB_IDENTITY_TOKEN_FILE is set without AWS_ROLE_ARN")
	}

	// With static YAML credentials (matching runtime findBucketRegionWithHTTPClient),
	// ResolveSDKRegion succeeds and returns us-west-2.
	client := NewReplicaClient()
	client.AccessKeyID = "static-key"
	client.SecretAccessKey = "static-secret"
	region, source, err := client.ResolveSDKRegion(t.Context())
	if err != nil {
		t.Fatalf("client.ResolveSDKRegion(): %v", err)
	}
	if region != "us-west-2" || source != "AWS_REGION" {
		t.Errorf("client.ResolveSDKRegion() = (%q, %q), want (us-west-2, AWS_REGION)", region, source)
	}
}
