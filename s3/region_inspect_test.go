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
}
