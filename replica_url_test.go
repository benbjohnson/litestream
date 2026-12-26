package litestream_test

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/abs"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/gs"
	"github.com/benbjohnson/litestream/nats"
	"github.com/benbjohnson/litestream/oss"
	"github.com/benbjohnson/litestream/s3"
	"github.com/benbjohnson/litestream/sftp"
	"github.com/benbjohnson/litestream/webdav"
)

func TestNewReplicaClientFromURL(t *testing.T) {
	t.Run("S3", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("s3://mybucket/path/to/db")
		if err != nil {
			t.Fatal(err)
		}
		if client.Type() != "s3" {
			t.Errorf("expected type 's3', got %q", client.Type())
		}
		s3Client, ok := client.(*s3.ReplicaClient)
		if !ok {
			t.Fatalf("expected *s3.ReplicaClient, got %T", client)
		}
		if s3Client.Bucket != "mybucket" {
			t.Errorf("expected bucket 'mybucket', got %q", s3Client.Bucket)
		}
		if s3Client.Path != "path/to/db" {
			t.Errorf("expected path 'path/to/db', got %q", s3Client.Path)
		}
	})

	t.Run("S3WithQueryParams", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("s3://mybucket/db?endpoint=localhost:9000&region=us-west-2")
		if err != nil {
			t.Fatal(err)
		}
		s3Client, ok := client.(*s3.ReplicaClient)
		if !ok {
			t.Fatalf("expected *s3.ReplicaClient, got %T", client)
		}
		if s3Client.Endpoint != "http://localhost:9000" {
			t.Errorf("expected endpoint 'http://localhost:9000', got %q", s3Client.Endpoint)
		}
		if s3Client.Region != "us-west-2" {
			t.Errorf("expected region 'us-west-2', got %q", s3Client.Region)
		}
	})

	t.Run("File", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("file:///tmp/replica")
		if err != nil {
			t.Fatal(err)
		}
		if client.Type() != "file" {
			t.Errorf("expected type 'file', got %q", client.Type())
		}
		fileClient, ok := client.(*file.ReplicaClient)
		if !ok {
			t.Fatalf("expected *file.ReplicaClient, got %T", client)
		}
		if fileClient.Path() != "/tmp/replica" {
			t.Errorf("expected path '/tmp/replica', got %q", fileClient.Path())
		}
	})

	t.Run("GS", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("gs://mybucket/path")
		if err != nil {
			t.Fatal(err)
		}
		if client.Type() != "gs" {
			t.Errorf("expected type 'gs', got %q", client.Type())
		}
		gsClient, ok := client.(*gs.ReplicaClient)
		if !ok {
			t.Fatalf("expected *gs.ReplicaClient, got %T", client)
		}
		if gsClient.Bucket != "mybucket" {
			t.Errorf("expected bucket 'mybucket', got %q", gsClient.Bucket)
		}
		if gsClient.Path != "path" {
			t.Errorf("expected path 'path', got %q", gsClient.Path)
		}
	})

	t.Run("GS_MissingBucket", func(t *testing.T) {
		_, err := litestream.NewReplicaClientFromURL("gs:///path")
		if err == nil {
			t.Fatal("expected error for missing bucket")
		}
	})

	t.Run("ABS", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("abs://mycontainer/path")
		if err != nil {
			t.Fatal(err)
		}
		if client.Type() != "abs" {
			t.Errorf("expected type 'abs', got %q", client.Type())
		}
		absClient, ok := client.(*abs.ReplicaClient)
		if !ok {
			t.Fatalf("expected *abs.ReplicaClient, got %T", client)
		}
		if absClient.Bucket != "mycontainer" {
			t.Errorf("expected bucket 'mycontainer', got %q", absClient.Bucket)
		}
		if absClient.Path != "path" {
			t.Errorf("expected path 'path', got %q", absClient.Path)
		}
	})

	t.Run("ABS_WithAccount", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("abs://myaccount@mycontainer/path")
		if err != nil {
			t.Fatal(err)
		}
		absClient, ok := client.(*abs.ReplicaClient)
		if !ok {
			t.Fatalf("expected *abs.ReplicaClient, got %T", client)
		}
		if absClient.AccountName != "myaccount" {
			t.Errorf("expected account 'myaccount', got %q", absClient.AccountName)
		}
		if absClient.Bucket != "mycontainer" {
			t.Errorf("expected bucket 'mycontainer', got %q", absClient.Bucket)
		}
	})

	t.Run("ABS_WithEndpoint", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("abs://devstoreaccount1@mycontainer/path?endpoint=http%3A%2F%2F127.0.0.1%3A10000%2Fdevstoreaccount1")
		if err != nil {
			t.Fatal(err)
		}
		absClient, ok := client.(*abs.ReplicaClient)
		if !ok {
			t.Fatalf("expected *abs.ReplicaClient, got %T", client)
		}
		if absClient.Endpoint != "http://127.0.0.1:10000/devstoreaccount1" {
			t.Errorf("expected endpoint 'http://127.0.0.1:10000/devstoreaccount1', got %q", absClient.Endpoint)
		}
		if absClient.AccountName != "devstoreaccount1" || absClient.Bucket != "mycontainer" || absClient.Path != "path" {
			t.Errorf("account, bucket, path = %q, %q, %q", absClient.AccountName, absClient.Bucket, absClient.Path)
		}
	})

	t.Run("ABS_MissingBucket", func(t *testing.T) {
		_, err := litestream.NewReplicaClientFromURL("abs:///path")
		if err == nil {
			t.Fatal("expected error for missing bucket")
		}
	})

	t.Run("SFTP", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("sftp://myuser@host.example.com/path")
		if err != nil {
			t.Fatal(err)
		}
		if client.Type() != "sftp" {
			t.Errorf("expected type 'sftp', got %q", client.Type())
		}
		sftpClient, ok := client.(*sftp.ReplicaClient)
		if !ok {
			t.Fatalf("expected *sftp.ReplicaClient, got %T", client)
		}
		if sftpClient.Host != "host.example.com" {
			t.Errorf("expected host 'host.example.com', got %q", sftpClient.Host)
		}
		if sftpClient.User != "myuser" {
			t.Errorf("expected user 'myuser', got %q", sftpClient.User)
		}
		if sftpClient.Path != "path" {
			t.Errorf("expected path 'path', got %q", sftpClient.Path)
		}
	})

	t.Run("SFTP_WithPassword", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("sftp://myuser:secret@host.example.com/path")
		if err != nil {
			t.Fatal(err)
		}
		sftpClient, ok := client.(*sftp.ReplicaClient)
		if !ok {
			t.Fatalf("expected *sftp.ReplicaClient, got %T", client)
		}
		if sftpClient.User != "myuser" {
			t.Errorf("expected user 'myuser', got %q", sftpClient.User)
		}
		if sftpClient.Password != "secret" {
			t.Errorf("expected password 'secret', got %q", sftpClient.Password)
		}
	})

	t.Run("SFTP_RequiresUserError", func(t *testing.T) {
		_, err := litestream.NewReplicaClientFromURL("sftp://host.example.com/path")
		if err == nil {
			t.Fatal("expected error for missing user")
		}
	})

	t.Run("SFTP_MissingHost", func(t *testing.T) {
		_, err := litestream.NewReplicaClientFromURL("sftp:///path")
		if err == nil {
			t.Fatal("expected error for missing host")
		}
	})

	t.Run("WebDAV", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("webdav://host.example.com/path")
		if err != nil {
			t.Fatal(err)
		}
		if client.Type() != "webdav" {
			t.Errorf("expected type 'webdav', got %q", client.Type())
		}
		webdavClient, ok := client.(*webdav.ReplicaClient)
		if !ok {
			t.Fatalf("expected *webdav.ReplicaClient, got %T", client)
		}
		if webdavClient.URL != "http://host.example.com" {
			t.Errorf("expected URL 'http://host.example.com', got %q", webdavClient.URL)
		}
		if webdavClient.Path != "path" {
			t.Errorf("expected path 'path', got %q", webdavClient.Path)
		}
	})

	t.Run("WebDAVS", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("webdavs://host.example.com/path")
		if err != nil {
			t.Fatal(err)
		}
		if client.Type() != "webdav" {
			t.Errorf("expected type 'webdav', got %q", client.Type())
		}
		webdavClient, ok := client.(*webdav.ReplicaClient)
		if !ok {
			t.Fatalf("expected *webdav.ReplicaClient, got %T", client)
		}
		if webdavClient.URL != "https://host.example.com" {
			t.Errorf("expected URL 'https://host.example.com', got %q", webdavClient.URL)
		}
	})

	t.Run("WebDAV_WithCredentials", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("webdav://myuser:secret@host.example.com/path")
		if err != nil {
			t.Fatal(err)
		}
		webdavClient, ok := client.(*webdav.ReplicaClient)
		if !ok {
			t.Fatalf("expected *webdav.ReplicaClient, got %T", client)
		}
		if webdavClient.Username != "myuser" {
			t.Errorf("expected username 'myuser', got %q", webdavClient.Username)
		}
		if webdavClient.Password != "secret" {
			t.Errorf("expected password 'secret', got %q", webdavClient.Password)
		}
		if webdavClient.URL != "http://host.example.com" {
			t.Errorf("expected URL 'http://host.example.com', got %q", webdavClient.URL)
		}
	})

	t.Run("WebDAVS_WithCredentials", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("webdavs://myuser:secret@host.example.com/path")
		if err != nil {
			t.Fatal(err)
		}
		webdavClient, ok := client.(*webdav.ReplicaClient)
		if !ok {
			t.Fatalf("expected *webdav.ReplicaClient, got %T", client)
		}
		if webdavClient.Username != "myuser" {
			t.Errorf("expected username 'myuser', got %q", webdavClient.Username)
		}
		if webdavClient.Password != "secret" {
			t.Errorf("expected password 'secret', got %q", webdavClient.Password)
		}
		if webdavClient.URL != "https://host.example.com" {
			t.Errorf("expected URL 'https://host.example.com', got %q", webdavClient.URL)
		}
	})

	t.Run("WebDAV_MissingHost", func(t *testing.T) {
		_, err := litestream.NewReplicaClientFromURL("webdav:///path")
		if err == nil {
			t.Fatal("expected error for missing host")
		}
	})

	t.Run("NATS", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("nats://localhost:4222/mybucket")
		if err != nil {
			t.Fatal(err)
		}
		if client.Type() != "nats" {
			t.Errorf("expected type 'nats', got %q", client.Type())
		}
		natsClient, ok := client.(*nats.ReplicaClient)
		if !ok {
			t.Fatalf("expected *nats.ReplicaClient, got %T", client)
		}
		if natsClient.URL != "nats://localhost:4222" {
			t.Errorf("expected URL 'nats://localhost:4222', got %q", natsClient.URL)
		}
		if natsClient.BucketName != "mybucket" {
			t.Errorf("expected bucket 'mybucket', got %q", natsClient.BucketName)
		}
	})

	t.Run("NATS_WithCredentials", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("nats://myuser:secret@localhost:4222/mybucket")
		if err != nil {
			t.Fatal(err)
		}
		natsClient, ok := client.(*nats.ReplicaClient)
		if !ok {
			t.Fatalf("expected *nats.ReplicaClient, got %T", client)
		}
		if natsClient.Username != "myuser" {
			t.Errorf("expected username 'myuser', got %q", natsClient.Username)
		}
		if natsClient.Password != "secret" {
			t.Errorf("expected password 'secret', got %q", natsClient.Password)
		}
		if natsClient.URL != "nats://localhost:4222" {
			t.Errorf("expected URL 'nats://localhost:4222', got %q", natsClient.URL)
		}
	})

	t.Run("NATS_MissingBucket", func(t *testing.T) {
		_, err := litestream.NewReplicaClientFromURL("nats://localhost:4222/")
		if err == nil {
			t.Fatal("expected error for missing bucket")
		}
	})

	t.Run("OSS", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("oss://mybucket/path")
		if err != nil {
			t.Fatal(err)
		}
		if client.Type() != "oss" {
			t.Errorf("expected type 'oss', got %q", client.Type())
		}
		ossClient, ok := client.(*oss.ReplicaClient)
		if !ok {
			t.Fatalf("expected *oss.ReplicaClient, got %T", client)
		}
		if ossClient.Bucket != "mybucket" {
			t.Errorf("expected bucket 'mybucket', got %q", ossClient.Bucket)
		}
		if ossClient.Path != "path" {
			t.Errorf("expected path 'path', got %q", ossClient.Path)
		}
	})

	t.Run("OSS_WithRegion", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("oss://mybucket.oss-cn-shanghai.aliyuncs.com/path")
		if err != nil {
			t.Fatal(err)
		}
		ossClient, ok := client.(*oss.ReplicaClient)
		if !ok {
			t.Fatalf("expected *oss.ReplicaClient, got %T", client)
		}
		if ossClient.Bucket != "mybucket" {
			t.Errorf("expected bucket 'mybucket', got %q", ossClient.Bucket)
		}
		// Note: Region is extracted without the 'oss-' prefix
		if ossClient.Region != "cn-shanghai" {
			t.Errorf("expected region 'cn-shanghai', got %q", ossClient.Region)
		}
	})

	t.Run("OSS_MissingBucket", func(t *testing.T) {
		_, err := litestream.NewReplicaClientFromURL("oss:///path")
		if err == nil {
			t.Fatal("expected error for missing bucket")
		}
	})

	// Note: file:// with empty path returns "." due to path.Clean behavior.
	// This is technically valid but may not be the intended behavior.
	t.Run("File_EmptyPathReturnsDot", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("file://")
		if err != nil {
			t.Fatal(err)
		}
		fileClient, ok := client.(*file.ReplicaClient)
		if !ok {
			t.Fatalf("expected *file.ReplicaClient, got %T", client)
		}
		// path.Clean("") returns "." which passes the empty check
		if fileClient.Path() != "." {
			t.Errorf("expected path '.', got %q", fileClient.Path())
		}
	})

	t.Run("S3_ARN", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("s3://arn:aws:s3:us-east-1:123456789012:accesspoint/db-access/backups")
		if err != nil {
			t.Fatal(err)
		}
		s3Client, ok := client.(*s3.ReplicaClient)
		if !ok {
			t.Fatalf("expected *s3.ReplicaClient, got %T", client)
		}
		if s3Client.Bucket != "arn:aws:s3:us-east-1:123456789012:accesspoint/db-access" {
			t.Errorf("expected bucket ARN, got %q", s3Client.Bucket)
		}
		if s3Client.Path != "backups" {
			t.Errorf("expected path 'backups', got %q", s3Client.Path)
		}
	})

	t.Run("S3_ARN_WithQueryParams", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("s3://arn:aws:s3:us-east-1:123456789012:accesspoint/db-access/backups?sign-payload=false")
		if err != nil {
			t.Fatal(err)
		}
		s3Client, ok := client.(*s3.ReplicaClient)
		if !ok {
			t.Fatalf("expected *s3.ReplicaClient, got %T", client)
		}
		if s3Client.Bucket != "arn:aws:s3:us-east-1:123456789012:accesspoint/db-access" {
			t.Errorf("expected bucket ARN, got %q", s3Client.Bucket)
		}
		if s3Client.Path != "backups" {
			t.Errorf("expected path 'backups', got %q", s3Client.Path)
		}
		if s3Client.SignPayload != false {
			t.Errorf("expected SignPayload=false from query param, got %v", s3Client.SignPayload)
		}
	})

	t.Run("S3_MissingBucket", func(t *testing.T) {
		_, err := litestream.NewReplicaClientFromURL("s3:///path")
		if err == nil {
			t.Fatal("expected error for missing bucket")
		}
	})

	t.Run("EmptyURL", func(t *testing.T) {
		_, err := litestream.NewReplicaClientFromURL("")
		if err == nil {
			t.Fatal("expected error for empty URL")
		}
	})

	t.Run("UnsupportedScheme", func(t *testing.T) {
		_, err := litestream.NewReplicaClientFromURL("unknown://bucket/path")
		if err == nil {
			t.Fatal("expected error for unsupported scheme")
		}
	})

	t.Run("InvalidURL", func(t *testing.T) {
		_, err := litestream.NewReplicaClientFromURL("not-a-valid-url")
		if err == nil {
			t.Fatal("expected error for invalid URL")
		}
	})
}

func TestReplicaTypeFromURL(t *testing.T) {
	tests := []struct {
		url      string
		expected string
	}{
		{"s3://bucket/path", "s3"},
		{"gs://bucket/path", "gs"},
		{"abs://container/path", "abs"},
		{"file:///path/to/replica", "file"},
		{"sftp://host/path", "sftp"},
		{"webdav://host/path", "webdav"},
		{"webdavs://host/path", "webdav"},
		{"nats://host/bucket", "nats"},
		{"oss://bucket/path", "oss"},
		{"rook-ceph-rgw:8080", ""},
		{"", ""},
		{"invalid", ""},
	}

	for _, tt := range tests {
		t.Run(tt.url, func(t *testing.T) {
			got := litestream.ReplicaTypeFromURL(tt.url)
			if got != tt.expected {
				t.Errorf("ReplicaTypeFromURL(%q) = %q, want %q", tt.url, got, tt.expected)
			}
		})
	}
}

func TestIsURL(t *testing.T) {
	tests := []struct {
		s        string
		expected bool
	}{
		{"s3://bucket/path", true},
		{"file:///path", true},
		{"https://example.com", true},
		{"/path/to/file", false},
		{"relative/path", false},
		{"", false},
	}

	for _, tt := range tests {
		t.Run(tt.s, func(t *testing.T) {
			got := litestream.IsURL(tt.s)
			if got != tt.expected {
				t.Errorf("IsURL(%q) = %v, want %v", tt.s, got, tt.expected)
			}
		})
	}
}

func TestBoolQueryValue(t *testing.T) {
	t.Run("True values", func(t *testing.T) {
		for _, v := range []string{"true", "True", "TRUE", "1", "t", "yes"} {
			query := make(map[string][]string)
			query["key"] = []string{v}
			value, ok := litestream.BoolQueryValue(query, "key")
			if !ok {
				t.Errorf("BoolQueryValue with %q should be ok", v)
			}
			if !value {
				t.Errorf("BoolQueryValue with %q should be true", v)
			}
		}
	})

	t.Run("False values", func(t *testing.T) {
		for _, v := range []string{"false", "False", "FALSE", "0", "f", "no"} {
			query := make(map[string][]string)
			query["key"] = []string{v}
			value, ok := litestream.BoolQueryValue(query, "key")
			if !ok {
				t.Errorf("BoolQueryValue with %q should be ok", v)
			}
			if value {
				t.Errorf("BoolQueryValue with %q should be false", v)
			}
		}
	})

	t.Run("Missing key", func(t *testing.T) {
		query := make(map[string][]string)
		_, ok := litestream.BoolQueryValue(query, "key")
		if ok {
			t.Error("BoolQueryValue with missing key should not be ok")
		}
	})

	t.Run("Multiple keys", func(t *testing.T) {
		query := make(map[string][]string)
		query["key2"] = []string{"true"}
		value, ok := litestream.BoolQueryValue(query, "key1", "key2")
		if !ok {
			t.Error("BoolQueryValue should find second key")
		}
		if !value {
			t.Error("BoolQueryValue should return true for second key")
		}
	})

	t.Run("Nil query", func(t *testing.T) {
		_, ok := litestream.BoolQueryValue(nil, "key")
		if ok {
			t.Error("BoolQueryValue with nil query should not be ok")
		}
	})

	t.Run("Invalid value returns false with ok", func(t *testing.T) {
		query := make(map[string][]string)
		query["key"] = []string{"invalid"}
		value, ok := litestream.BoolQueryValue(query, "key")
		if !ok {
			t.Error("BoolQueryValue with invalid value should be ok")
		}
		if value {
			t.Error("BoolQueryValue with invalid value should be false")
		}
	})
}

func TestIntQueryValue(t *testing.T) {
	t.Run("Key present", func(t *testing.T) {
		query := make(map[string][]string)
		query["key"] = []string{"1048576"}
		value, ok, err := litestream.IntQueryValue(query, "key")
		if err != nil {
			t.Fatalf("IntQueryValue returned error: %v", err)
		}
		if !ok {
			t.Error("IntQueryValue with present key should be ok")
		}
		if value != 1048576 {
			t.Errorf("IntQueryValue = %d, want 1048576", value)
		}
	})

	t.Run("Missing key", func(t *testing.T) {
		query := make(map[string][]string)
		value, ok, err := litestream.IntQueryValue(query, "key")
		if err != nil {
			t.Fatalf("IntQueryValue returned error: %v", err)
		}
		if ok {
			t.Error("IntQueryValue with missing key should not be ok")
		}
		if value != 0 {
			t.Errorf("IntQueryValue = %d, want 0", value)
		}
	})

	t.Run("Alias order", func(t *testing.T) {
		query := make(map[string][]string)
		query["key1"] = []string{"100"}
		query["key2"] = []string{"200"}
		value, ok, err := litestream.IntQueryValue(query, "key1", "key2")
		if err != nil {
			t.Fatalf("IntQueryValue returned error: %v", err)
		}
		if !ok {
			t.Error("IntQueryValue should find first key")
		}
		if value != 100 {
			t.Errorf("IntQueryValue = %d, want 100 (first key wins)", value)
		}
	})

	t.Run("Second key used when first absent", func(t *testing.T) {
		query := make(map[string][]string)
		query["key2"] = []string{"200"}
		value, ok, err := litestream.IntQueryValue(query, "key1", "key2")
		if err != nil {
			t.Fatalf("IntQueryValue returned error: %v", err)
		}
		if !ok {
			t.Error("IntQueryValue should find second key")
		}
		if value != 200 {
			t.Errorf("IntQueryValue = %d, want 200", value)
		}
	})

	t.Run("Nil query", func(t *testing.T) {
		value, ok, err := litestream.IntQueryValue(nil, "key")
		if err != nil {
			t.Fatalf("IntQueryValue returned error: %v", err)
		}
		if ok {
			t.Error("IntQueryValue with nil query should not be ok")
		}
		if value != 0 {
			t.Errorf("IntQueryValue = %d, want 0", value)
		}
	})

	t.Run("Empty value not set", func(t *testing.T) {
		query := make(map[string][]string)
		query["key"] = []string{""}
		_, ok, err := litestream.IntQueryValue(query, "key")
		if err != nil {
			t.Fatalf("IntQueryValue returned error: %v", err)
		}
		if ok {
			t.Error("IntQueryValue with empty value should not be ok")
		}
	})

	t.Run("Invalid values return error", func(t *testing.T) {
		for _, v := range []string{"abc", "0", "-5"} {
			query := make(map[string][]string)
			query["key"] = []string{v}
			_, _, err := litestream.IntQueryValue(query, "key")
			if err == nil {
				t.Errorf("IntQueryValue with %q should return error", v)
			}
		}
	})

	t.Run("Large value", func(t *testing.T) {
		query := make(map[string][]string)
		query["key"] = []string{"10737418240"}
		value, ok, err := litestream.IntQueryValue(query, "key")
		if err != nil {
			t.Fatalf("IntQueryValue returned error: %v", err)
		}
		if !ok {
			t.Error("IntQueryValue with large value should be ok")
		}
		if value != 10737418240 {
			t.Errorf("IntQueryValue = %d, want 10737418240", value)
		}
	})
}

func TestIsTigrisEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		expected bool
	}{
		{"https://fly.storage.tigris.dev:443", true},
		{"http://fly.storage.tigris.dev:8080", true},
		{"fly.storage.tigris.dev:443", true},
		{"https://fly.storage.tigris.dev:8443/storage/v1/s3", true},
		{"https://fly.storage.tigris.dev.example.com:443", false},
		{"https://user@fly.storage.tigris.dev:443", false},
		{"https://t3.storage.dev:443", true},
		{"fly.storage.tigris.dev", true},
		{"FLY.STORAGE.TIGRIS.DEV", true},
		{"https://fly.storage.tigris.dev", true},
		{"http://fly.storage.tigris.dev", true},
		{"t3.storage.dev", true},
		{"T3.STORAGE.DEV", true},
		{"https://t3.storage.dev", true},
		{"http://t3.storage.dev", true},
		{"s3.amazonaws.com", false},
		{"localhost:9000", false},
		{"", false},
		{"   ", false},
		{"https://s3.us-east-1.amazonaws.com", false},
	}

	for _, tt := range tests {
		t.Run(tt.endpoint, func(t *testing.T) {
			got := litestream.IsTigrisEndpoint(tt.endpoint)
			if got != tt.expected {
				t.Errorf("IsTigrisEndpoint(%q) = %v, want %v", tt.endpoint, got, tt.expected)
			}
		})
	}
}

func TestIsGoogleCloudStorageEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		expected bool
	}{
		{"https://storage.googleapis.com:443", true},
		{"http://storage.googleapis.com:8080", true},
		{"storage.googleapis.com:443", true},
		{"https://storage.googleapis.com:8443/storage/v1/s3", true},
		{"https://storage.googleapis.com.example.com:443", false},
		{"https://user@storage.googleapis.com:443", false},
		{"storage.googleapis.com", true},
		{"STORAGE.GOOGLEAPIS.COM", true},
		{"https://storage.googleapis.com", true},
		{"https://storage.googleapis.com:443", true},
		{"https://storage.googleapis.com.", true},
		{"http://storage.googleapis.com", true},
		{"https://storage.googleapis.com/path", true},
		{"https://storage.me-central2.rep.googleapis.com", true},
		{"https://us-central1-storage.googleapis.com", true},
		{"https://US-CENTRAL1-STORAGE.GOOGLEAPIS.COM", true},
		{"https://us-central1-storage.googleapis.com:443", true},
		{"https://us-central1-storage.googleapis.com.", true},
		{"https://storage.mtls.googleapis.com", true},
		{"https://storage-download.googleapis.com", true},
		{"https://storage-upload.googleapis.com", true},
		{"https://storage.googleapis.com.evil.com", false},
		{"https://us-central1-storage.googleapis.com.evil.com", false},
		{"https://storage.mtls.googleapis.com.evil.com", false},
		{"https://attacker@storage.googleapis.com", false},
		{"attacker@storage.googleapis.com", false},
		{"storage.googleapis.com@evil.com", false},
		{"https://bucket.storage.googleapis.com", false},
		{"https://backup-storage.storage.me-central2.rep.googleapis.com", false},
		{"https://backup-storage.us-central1-storage.googleapis.com", false},
		{"https://storageinsights.googleapis.com", false},
		{"https://storage..googleapis.com", false},
		{"https://example.com", false},
		{"", false},
		{"   ", false},
	}

	for _, tt := range tests {
		t.Run(tt.endpoint, func(t *testing.T) {
			got := litestream.IsGoogleCloudStorageEndpoint(tt.endpoint)
			if got != tt.expected {
				t.Errorf("IsGoogleCloudStorageEndpoint(%q) = %v, want %v", tt.endpoint, got, tt.expected)
			}
		})
	}
}

func TestRegionFromS3ARN(t *testing.T) {
	tests := []struct {
		arn      string
		expected string
	}{
		{"arn:aws:s3:us-east-1:123456789012:accesspoint/db-access", "us-east-1"},
		{"arn:aws:s3:eu-west-1:123456789012:accesspoint/db-access", "eu-west-1"},
		{"arn:aws:s3:ap-southeast-2:123456789012:accesspoint/db-access", "ap-southeast-2"},
		{"arn:aws:s3::123456789012:accesspoint/db-access", ""},
		{"invalid-arn", ""},
		{"", ""},
		{"arn:aws:s3", ""},
	}

	for _, tt := range tests {
		t.Run(tt.arn, func(t *testing.T) {
			got := litestream.RegionFromS3ARN(tt.arn)
			if got != tt.expected {
				t.Errorf("RegionFromS3ARN(%q) = %q, want %q", tt.arn, got, tt.expected)
			}
		})
	}
}

func TestCleanReplicaURLPath(t *testing.T) {
	tests := []struct {
		path     string
		expected string
	}{
		{"", ""},
		{"path", "path"},
		{"/path", "path"},
		{"path/", "path"},
		{"/path/", "path"},
		{"path/to/db", "path/to/db"},
		{"/path/to/db", "path/to/db"},
		{"//path//to//db", "path/to/db"},
		{".", ""},
		{"/.", ""},
		{"./path", "path"},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			got := litestream.CleanReplicaURLPath(tt.path)
			if got != tt.expected {
				t.Errorf("CleanReplicaURLPath(%q) = %q, want %q", tt.path, got, tt.expected)
			}
		})
	}
}

func TestParseReplicaURL_FilePath(t *testing.T) {
	for _, tt := range []struct {
		name string
		url  string
		path string
	}{
		{name: "Plain", url: "file:///backups/db", path: "/backups/db"},
		{name: "Space", url: "file:///backups/daily backup", path: "/backups/daily backup"},
		{name: "EscapedSpace", url: "file:///backups/daily%20backup", path: "/backups/daily backup"},
		{name: "Unicode", url: "file:///backups/备份", path: "/backups/备份"},
		{name: "EscapedUnicode", url: "file:///backups/%E5%A4%87%E4%BB%BD", path: "/backups/备份"},
		{name: "ReservedCharacters", url: "file:///backups/db%23%3F%25", path: "/backups/db#?%"},
		{name: "DecodeOnce", url: "file:///backups/db%2520", path: "/backups/db%20"},
		{name: "Plus", url: "file:///backups/db+1", path: "/backups/db+1"},
		{name: "EscapedSlash", url: "file:///backups/daily%2Fdb", path: "/backups/daily/db"},
		{name: "Query", url: "file:///backups/daily%20backup?ignored=value", path: "/backups/daily backup"},
		{name: "PlainHost", url: "file://backups/db", path: "/backups/db"},
		{name: "Host", url: "file://backups/daily%20backup", path: "/backups/daily backup"},
		{name: "Empty", url: "file://", path: "."},
	} {
		t.Run(tt.name, func(t *testing.T) {
			scheme, host, path, query, userinfo, err := litestream.ParseReplicaURLWithQuery(tt.url)
			if err != nil {
				t.Fatal(err)
			}
			if scheme != "file" || host != "" || path != tt.path || query != nil || userinfo != nil {
				t.Fatalf("ParseReplicaURLWithQuery() = (%q, %q, %q, %v, %v), want (file, empty, %q, nil, nil)", scheme, host, path, query, userinfo, tt.path)
			}
			client, err := litestream.NewReplicaClientFromURL(tt.url)
			if err != nil {
				t.Fatal(err)
			}
			if got := client.(*file.ReplicaClient).Path(); got != tt.path {
				t.Fatalf("file replica path = %q, want %q", got, tt.path)
			}
		})
	}
}

// On Windows, a file URL that names a drive (file:///C:/backups) replicates to
// that drive's path, C:/backups. Elsewhere the URL path is used unchanged.
func TestParseReplicaURL_WindowsDrivePath(t *testing.T) {
	for _, tt := range []struct {
		name        string
		url         string
		wantWindows string
		wantOther   string
	}{
		{name: "ThreeSlashes", url: "file:///C:/backups/db", wantWindows: "C:/backups/db", wantOther: "/C:/backups/db"},
		{name: "DriveAsHost", url: "file://C:/backups/db", wantWindows: "C:/backups/db", wantOther: "/C:/backups/db"},
		{name: "DriveRoot", url: "file:///D:/", wantWindows: "D:/", wantOther: "/D:"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			want := tt.wantOther
			if runtime.GOOS == "windows" {
				want = tt.wantWindows
			}
			_, _, path, err := litestream.ParseReplicaURL(tt.url)
			if err != nil {
				t.Fatal(err)
			}
			if path != want {
				t.Fatalf("ParseReplicaURL(%q) path = %q, want %q", tt.url, path, want)
			}
			client, err := litestream.NewReplicaClientFromURL(tt.url)
			if err != nil {
				t.Fatal(err)
			}
			if got := client.(*file.ReplicaClient).Path(); got != want {
				t.Fatalf("file replica path = %q, want %q", got, want)
			}
		})
	}

	t.Run("Escaped", func(t *testing.T) {
		rawURL := "file:///C:/daily%20backup"
		want := "/C:/daily backup"
		if runtime.GOOS == "windows" {
			base := filepath.ToSlash(t.TempDir())
			rawURL = "file:///" + strings.ReplaceAll(base, " ", "%20") + "/daily%20backup"
			want = base + "/daily backup"
		}
		_, _, path, err := litestream.ParseReplicaURL(rawURL)
		if err != nil {
			t.Fatal(err)
		}
		if path != want {
			t.Fatalf("ParseReplicaURL(%q) path = %q, want %q", rawURL, path, want)
		}
		client, err := litestream.NewReplicaClientFromURL(rawURL)
		if err != nil {
			t.Fatal(err)
		}
		if got := client.(*file.ReplicaClient).Path(); got != want {
			t.Fatalf("file replica path = %q, want %q", got, want)
		}
	})

	t.Run("CreatesDirectoryOnWindows", func(t *testing.T) {
		if runtime.GOOS != "windows" {
			t.Skip("a drive-letter path is only a real path on Windows")
		}
		dir := filepath.Join(t.TempDir(), "replica")
		_, _, path, err := litestream.ParseReplicaURL("file:///" + filepath.ToSlash(dir))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(path, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", path, err)
		}
		if _, err := os.Stat(dir); err != nil {
			t.Fatalf("replica directory not created at %q: %v", dir, err)
		}
	})
}

func TestResolveLegacyFileReplicaPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("file URLs in this test use POSIX paths")
	}

	setup := func(t *testing.T, createLegacy, createDecoded bool) (rawURL, decoded, legacy string) {
		t.Helper()
		dir := t.TempDir()
		decoded = filepath.Join(dir, "daily backup")
		legacy = filepath.Join(dir, "daily%20backup")
		for _, tt := range []struct {
			create bool
			path   string
		}{{createLegacy, legacy}, {createDecoded, decoded}} {
			if tt.create {
				if err := os.Mkdir(tt.path, 0o755); err != nil {
					t.Fatal(err)
				}
			}
		}
		return "file://" + decoded, decoded, legacy
	}

	t.Run("NeitherExists", func(t *testing.T) {
		_, decoded, legacy := setup(t, false, false)
		if got, err := litestream.ResolveLegacyFileReplicaPath(nil, decoded, legacy); err != nil {
			t.Fatal(err)
		} else if got != decoded {
			t.Fatalf("path = %q, want %q", got, decoded)
		}
	})

	t.Run("DecodedExists", func(t *testing.T) {
		_, decoded, legacy := setup(t, false, true)
		if got, err := litestream.ResolveLegacyFileReplicaPath(nil, decoded, legacy); err != nil {
			t.Fatal(err)
		} else if got != decoded {
			t.Fatalf("path = %q, want %q", got, decoded)
		}
	})

	t.Run("LegacyExists", func(t *testing.T) {
		rawURL, decoded, legacy := setup(t, true, false)
		var buf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&buf, nil))
		if got, err := litestream.ResolveLegacyFileReplicaPath(logger, decoded, legacy); err != nil {
			t.Fatal(err)
		} else if got != legacy {
			t.Fatalf("path = %q, want %q", got, legacy)
		}
		out := buf.String()
		for _, want := range []string{
			"level=WARN",
			"legacy file replica path detected",
			"path=" + legacy,
			`expected="` + decoded + `"`,
			`command="mv '` + legacy + `' '` + decoded + `'"`,
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("log output missing %q:\n%s", want, out)
			}
		}

		client, err := litestream.NewReplicaClientFromURL(rawURL)
		if err != nil {
			t.Fatal(err)
		} else if got := client.(*file.ReplicaClient).Path(); got != legacy {
			t.Fatalf("file replica path = %q, want %q", got, legacy)
		}
	})

	t.Run("BothExist", func(t *testing.T) {
		rawURL, decoded, legacy := setup(t, true, true)
		_, err := litestream.ResolveLegacyFileReplicaPath(nil, decoded, legacy)
		if err == nil || !strings.Contains(err.Error(), "both exist") {
			t.Fatalf("expected both-exist error, got %v", err)
		}
		if _, err := litestream.NewReplicaClientFromURL(rawURL); err == nil {
			t.Fatal("expected NewReplicaClientFromURL error")
		}
	})
}

func TestParseS3AccessPointURL(t *testing.T) {
	tests := []struct {
		name       string
		url        string
		wantScheme string
		wantHost   string
		wantPath   string
		wantQuery  map[string]string
		wantErr    bool
	}{
		{
			name:       "BasicARN",
			url:        "s3://arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point",
			wantScheme: "s3",
			wantHost:   "arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point",
			wantPath:   "",
			wantQuery:  nil,
		},
		{
			name:       "ARNWithPath",
			url:        "s3://arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point/backups/db",
			wantScheme: "s3",
			wantHost:   "arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point",
			wantPath:   "backups/db",
			wantQuery:  nil,
		},
		{
			name:       "ARNWithSingleQueryParam",
			url:        "s3://arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point?sign-payload=true",
			wantScheme: "s3",
			wantHost:   "arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point",
			wantPath:   "",
			wantQuery:  map[string]string{"sign-payload": "true"},
		},
		{
			name:       "ARNWithMultipleQueryParams",
			url:        "s3://arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point?sign-payload=false&region=us-west-2",
			wantScheme: "s3",
			wantHost:   "arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point",
			wantPath:   "",
			wantQuery:  map[string]string{"sign-payload": "false", "region": "us-west-2"},
		},
		{
			name:       "ARNWithPathAndQuery",
			url:        "s3://arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point/backups?sign-payload=true",
			wantScheme: "s3",
			wantHost:   "arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point",
			wantPath:   "backups",
			wantQuery:  map[string]string{"sign-payload": "true"},
		},
		{
			name:       "CaseInsensitiveScheme",
			url:        "S3://arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point",
			wantScheme: "s3",
			wantHost:   "arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point",
			wantPath:   "",
			wantQuery:  nil,
		},
		{
			name:       "EmptyQueryValue",
			url:        "s3://arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point?key=",
			wantScheme: "s3",
			wantHost:   "arn:aws:s3:us-east-1:123456789012:accesspoint/my-access-point",
			wantPath:   "",
			wantQuery:  map[string]string{"key": ""},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme, host, path, query, _, err := litestream.ParseReplicaURLWithQuery(tt.url)

			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if scheme != tt.wantScheme {
				t.Errorf("scheme = %q, want %q", scheme, tt.wantScheme)
			}
			if host != tt.wantHost {
				t.Errorf("host = %q, want %q", host, tt.wantHost)
			}
			if path != tt.wantPath {
				t.Errorf("path = %q, want %q", path, tt.wantPath)
			}

			if tt.wantQuery == nil {
				if len(query) > 0 {
					t.Errorf("query = %v, want nil/empty", query)
				}
			} else {
				for key, wantVal := range tt.wantQuery {
					if gotVal := query.Get(key); gotVal != wantVal {
						t.Errorf("query[%q] = %q, want %q", key, gotVal, wantVal)
					}
				}
			}
		})
	}
}

func TestIsDigitalOceanEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		expected bool
	}{
		{"https://sfo3.digitaloceanspaces.com:443", true},
		{"http://sfo3.digitaloceanspaces.com:8080", true},
		{"sfo3.digitaloceanspaces.com:443", true},
		{"https://sfo3.digitaloceanspaces.com:8443/storage/v1/s3", true},
		{"https://sfo3.digitaloceanspaces.com.example.com:443", false},
		{"https://user@sfo3.digitaloceanspaces.com:443", false},
		{"https://sfo3.digitaloceanspaces.com", true},
		{"https://nyc3.digitaloceanspaces.com", true},
		{"sfo3.digitaloceanspaces.com", true},
		{"https://s3.amazonaws.com", false},
		{"https://s3.filebase.com", false},
		{"", false},
	}
	for _, tt := range tests {
		t.Run(tt.endpoint, func(t *testing.T) {
			got := litestream.IsDigitalOceanEndpoint(tt.endpoint)
			if got != tt.expected {
				t.Errorf("IsDigitalOceanEndpoint(%q) = %v, want %v", tt.endpoint, got, tt.expected)
			}
		})
	}
}

func TestIsBackblazeEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		expected bool
	}{
		{"https://s3.us-west-002.backblazeb2.com:443", true},
		{"http://s3.us-west-002.backblazeb2.com:8080", true},
		{"s3.us-west-002.backblazeb2.com:443", true},
		{"https://s3.us-west-002.backblazeb2.com:8443/storage/v1/s3", true},
		{"https://s3.us-west-002.backblazeb2.com.example.com:443", false},
		{"https://user@s3.us-west-002.backblazeb2.com:443", false},
		{"https://s3.us-west-002.backblazeb2.com", true},
		{"https://s3.eu-central-003.backblazeb2.com", true},
		{"s3.us-west-002.backblazeb2.com", true},
		{"https://s3.amazonaws.com", false},
		{"https://s3.filebase.com", false},
		{"", false},
	}
	for _, tt := range tests {
		t.Run(tt.endpoint, func(t *testing.T) {
			got := litestream.IsBackblazeEndpoint(tt.endpoint)
			if got != tt.expected {
				t.Errorf("IsBackblazeEndpoint(%q) = %v, want %v", tt.endpoint, got, tt.expected)
			}
		})
	}
}

func TestIsFilebaseEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		expected bool
	}{
		{"https://s3.filebase.com:443", true},
		{"http://s3.filebase.com:8080", true},
		{"s3.filebase.com:443", true},
		{"https://s3.filebase.com:8443/storage/v1/s3", true},
		{"https://s3.filebase.com.example.com:443", false},
		{"https://user@s3.filebase.com:443", false},
		{"https://s3.filebase.com", true},
		{"http://s3.filebase.com", true},
		{"s3.filebase.com", true},
		{"https://s3.amazonaws.com", false},
		{"https://sfo3.digitaloceanspaces.com", false},
		{"", false},
	}
	for _, tt := range tests {
		t.Run(tt.endpoint, func(t *testing.T) {
			got := litestream.IsFilebaseEndpoint(tt.endpoint)
			if got != tt.expected {
				t.Errorf("IsFilebaseEndpoint(%q) = %v, want %v", tt.endpoint, got, tt.expected)
			}
		})
	}
}

func TestIsScalewayEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		expected bool
	}{
		{"https://s3.fr-par.scw.cloud:443", true},
		{"http://s3.fr-par.scw.cloud:8080", true},
		{"s3.fr-par.scw.cloud:443", true},
		{"https://s3.fr-par.scw.cloud:8443/storage/v1/s3", true},
		{"https://s3.fr-par.scw.cloud.example.com:443", false},
		{"https://user@s3.fr-par.scw.cloud:443", false},
		{"https://s3.fr-par.scw.cloud", true},
		{"https://s3.nl-ams.scw.cloud", true},
		{"s3.fr-par.scw.cloud", true},
		{"https://s3.amazonaws.com", false},
		{"https://s3.filebase.com", false},
		{"", false},
	}
	for _, tt := range tests {
		t.Run(tt.endpoint, func(t *testing.T) {
			got := litestream.IsScalewayEndpoint(tt.endpoint)
			if got != tt.expected {
				t.Errorf("IsScalewayEndpoint(%q) = %v, want %v", tt.endpoint, got, tt.expected)
			}
		})
	}
}

func TestIsCloudflareR2Endpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		expected bool
	}{
		{"https://abcdef123456.r2.cloudflarestorage.com:443", true},
		{"http://abcdef123456.r2.cloudflarestorage.com:8080", true},
		{"abcdef123456.r2.cloudflarestorage.com:443", true},
		{"https://abcdef123456.r2.cloudflarestorage.com:8443/storage/v1/s3", true},
		{"https://abcdef123456.r2.cloudflarestorage.com.example.com:443", false},
		{"https://user@abcdef123456.r2.cloudflarestorage.com:443", false},
		{"https://abcdef123456.r2.cloudflarestorage.com", true},
		{"https://account-id.r2.cloudflarestorage.com", true},
		{"abcdef123456.r2.cloudflarestorage.com", true},
		{"https://s3.amazonaws.com", false},
		{"https://s3.filebase.com", false},
		{"", false},
	}
	for _, tt := range tests {
		t.Run(tt.endpoint, func(t *testing.T) {
			got := litestream.IsCloudflareR2Endpoint(tt.endpoint)
			if got != tt.expected {
				t.Errorf("IsCloudflareR2Endpoint(%q) = %v, want %v", tt.endpoint, got, tt.expected)
			}
		})
	}
}

func TestIsSupabaseEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		expected bool
	}{
		{"https://myproject.supabase.co:443", true},
		{"http://myproject.supabase.co:8080", true},
		{"myproject.supabase.co:443", true},
		{"https://myproject.supabase.co:8443/storage/v1/s3", true},
		{"https://myproject.supabase.co.example.com:443", false},
		{"https://user@myproject.supabase.co:443", false},
		{"https://myproject.supabase.co/storage/v1/s3", true},
		{"https://abcdefghij.supabase.co", true},
		{"myproject.supabase.co", true},
		{"https://s3.amazonaws.com", false},
		{"https://s3.filebase.com", false},
		{"", false},
	}
	for _, tt := range tests {
		t.Run(tt.endpoint, func(t *testing.T) {
			got := litestream.IsSupabaseEndpoint(tt.endpoint)
			if got != tt.expected {
				t.Errorf("IsSupabaseEndpoint(%q) = %v, want %v", tt.endpoint, got, tt.expected)
			}
		})
	}
}

func TestIsNeonEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		expected bool
	}{
		{"https://br-cool-darkness-a1b2c3d4.storage.c-6.us-east-2.aws.neon.tech", true},
		{"br-cool-darkness-a1b2c3d4.storage.c-6.us-east-2.aws.neon.tech", true},
		{"https://br-cool-darkness-a1b2c3d4.storage.c-6.us-east-2.aws.neon.tech:443", true},
		{"https://mybucket.br-cool-darkness-a1b2c3d4.storage.c-2.eu-central-1.aws.neon.tech", true},
		{"https://ep-cool-darkness-a1b2c3d4.us-east-2.aws.neon.tech", false},
		{"https://br-x.storage.c-6.us-east-2.aws.neon.tech.example.com", false},
		{"https://console.neon.tech", false},
		{"https://s3.amazonaws.com", false},
		{"", false},
	}
	for _, tt := range tests {
		t.Run(tt.endpoint, func(t *testing.T) {
			got := litestream.IsNeonEndpoint(tt.endpoint)
			if got != tt.expected {
				t.Errorf("IsNeonEndpoint(%q) = %v, want %v", tt.endpoint, got, tt.expected)
			}
		})
	}
}

func TestIsHetznerEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		expected bool
	}{
		{"https://fsn1.your-objectstorage.com:443", true},
		{"http://fsn1.your-objectstorage.com:8080", true},
		{"fsn1.your-objectstorage.com:443", true},
		{"https://fsn1.your-objectstorage.com:8443/storage/v1/s3", true},
		{"https://fsn1.your-objectstorage.com.example.com:443", false},
		{"https://user@fsn1.your-objectstorage.com:443", false},
		{"fsn1.your-objectstorage.com", true},
		{"nbg1.your-objectstorage.com", true},
		{"https://fsn1.your-objectstorage.com", true},
		{"http://nbg1.your-objectstorage.com", true},
		{"s3.amazonaws.com", false},
		{"https://s3.filebase.com", false},
		{"", false},
	}

	for _, tt := range tests {
		t.Run(tt.endpoint, func(t *testing.T) {
			got := litestream.IsHetznerEndpoint(tt.endpoint)
			if got != tt.expected {
				t.Errorf("IsHetznerEndpoint(%q) = %v, want %v", tt.endpoint, got, tt.expected)
			}
		})
	}
}

func TestIsMinIOEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		expected bool
	}{
		{"https://minio.example.net:9443", true},
		{" HTTPS://MINIO.EXAMPLE.NET:9443 ", true},
		{"http://[::1]:9000", true},
		{"[::1]:9000", true},
		{"http://[::1]", false},
		{"https://minio.example.net", false},
		{"https://minio.example.net/path:9000", false},
		{"https://minio.example.net:invalid", false},
		{"https://user@minio.example.net:9000", false},
		{"https://sfo3.digitaloceanspaces.com:443", false},
		{"https://fsn1.your-objectstorage.com:443", false},
		{"https://storage.googleapis.com:443", false},
		{"http://localhost:9000", true},
		{"http://192.168.1.100:9000", true},
		{"minio.local:9000", true},
		{"https://s3.amazonaws.com", false},
		{"https://s3.filebase.com", false},
		{"https://sfo3.digitaloceanspaces.com", false},
		{"s3.filebase.com", false}, // No port, not MinIO
		{"", false},
	}
	for _, tt := range tests {
		t.Run(tt.endpoint, func(t *testing.T) {
			got := litestream.IsMinIOEndpoint(tt.endpoint)
			if got != tt.expected {
				t.Errorf("IsMinIOEndpoint(%q) = %v, want %v", tt.endpoint, got, tt.expected)
			}
		})
	}
}

func TestIsLocalEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		expected bool
	}{
		// Localhost variants
		{"localhost", true},
		{"localhost:9000", true},
		{"http://localhost:9000", true},
		{"https://localhost:9000", true},

		// Loopback IP
		{"127.0.0.1", true},
		{"127.0.0.1:9000", true},
		{"http://127.0.0.1:9000", true},

		// Private network ranges (RFC1918)
		{"192.168.1.100", true},
		{"192.168.1.100:9000", true},
		{"http://192.168.1.100:9000", true},
		{"10.0.0.1", true},
		{"10.0.0.1:9000", true},
		{"172.16.0.1", true},
		{"172.31.255.255", true},

		// .local and .localhost TLDs
		{"minio.local", true},
		{"minio.local:9000", true},
		{"http://minio.local:9000", true},
		{"dev.localhost", true},
		{"test.localhost:8080", true},

		// Non-local endpoints (cloud providers)
		{"s3.amazonaws.com", false},
		{"https://s3.amazonaws.com", false},
		{"abcdef.r2.cloudflarestorage.com", false},
		{"https://abcdef.r2.cloudflarestorage.com", false},
		{"fly.storage.tigris.dev", false},
		{"s3.us-west-000.backblazeb2.com", false},
		{"sfo3.digitaloceanspaces.com", false},
		{"s3.filebase.com", false},

		// Public addresses that share a prefix with private ranges
		{"172.2.0.1", false},
		{"172.217.14.100:9000", false},
		{"10.example.com", false},

		// Empty
		{"", false},
	}
	for _, tt := range tests {
		t.Run(tt.endpoint, func(t *testing.T) {
			got := litestream.IsLocalEndpoint(tt.endpoint)
			if got != tt.expected {
				t.Errorf("IsLocalEndpoint(%q) = %v, want %v", tt.endpoint, got, tt.expected)
			}
		})
	}
}

// TestS3ProviderDefaults tests that provider-specific defaults are applied
// when creating S3 clients from URLs with provider endpoints.
// These tests ensure edge case bugs like #912, #918, #940, #947 don't regress.
func TestS3ProviderDefaults(t *testing.T) {
	tests := []struct {
		name               string
		url                string
		wantSignPayload    bool
		wantForcePathStyle bool
		wantRequireMD5     bool
	}{
		{
			name:               "CloudflareR2_SignPayload",
			url:                "s3://mybucket/path?endpoint=https://account123.r2.cloudflarestorage.com",
			wantSignPayload:    true,
			wantForcePathStyle: true, // Custom endpoint default
			wantRequireMD5:     true,
		},
		{
			name:               "BackblazeB2_SignPayloadAndPathStyle",
			url:                "s3://mybucket/path?endpoint=https://s3.us-west-002.backblazeb2.com",
			wantSignPayload:    true,
			wantForcePathStyle: true,
			wantRequireMD5:     true,
		},
		{
			name:               "DigitalOcean_SignPayload",
			url:                "s3://mybucket/path?endpoint=https://sfo3.digitaloceanspaces.com",
			wantSignPayload:    true,
			wantForcePathStyle: true, // Custom endpoint default
			wantRequireMD5:     true,
		},
		{
			name:               "Scaleway_SignPayload",
			url:                "s3://mybucket/path?endpoint=https://s3.fr-par.scw.cloud",
			wantSignPayload:    true,
			wantForcePathStyle: true, // Custom endpoint default
			wantRequireMD5:     true,
		},
		{
			name:               "Filebase_SignPayloadAndPathStyle",
			url:                "s3://mybucket/path?endpoint=https://s3.filebase.com",
			wantSignPayload:    true,
			wantForcePathStyle: true,
			wantRequireMD5:     true,
		},
		{
			name:               "Tigris_SignPayloadNoMD5",
			url:                "s3://mybucket/path?endpoint=https://fly.storage.tigris.dev",
			wantSignPayload:    true,
			wantForcePathStyle: true, // Custom endpoint default
			wantRequireMD5:     false,
		},
		{
			name:               "MinIO_SignPayloadAndPathStyle",
			url:                "s3://mybucket/path?endpoint=http://localhost:9000",
			wantSignPayload:    true,
			wantForcePathStyle: true,
			wantRequireMD5:     true,
		},
		{
			name:               "Hetzner_SignPayload",
			url:                "s3://mybucket/path?endpoint=https://fsn1.your-objectstorage.com",
			wantSignPayload:    true,
			wantForcePathStyle: true,
			wantRequireMD5:     true,
		},
		{
			name:               "AWS_Defaults",
			url:                "s3://mybucket/path",
			wantSignPayload:    true, // Default
			wantForcePathStyle: false,
			wantRequireMD5:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := litestream.NewReplicaClientFromURL(tt.url)
			if err != nil {
				t.Fatalf("NewReplicaClientFromURL(%q) error: %v", tt.url, err)
			}

			s3Client, ok := client.(*s3.ReplicaClient)
			if !ok {
				t.Fatalf("expected *s3.ReplicaClient, got %T", client)
			}

			if s3Client.SignPayload != tt.wantSignPayload {
				t.Errorf("SignPayload = %v, want %v", s3Client.SignPayload, tt.wantSignPayload)
			}
			if s3Client.ForcePathStyle != tt.wantForcePathStyle {
				t.Errorf("ForcePathStyle = %v, want %v", s3Client.ForcePathStyle, tt.wantForcePathStyle)
			}
			if s3Client.RequireContentMD5 != tt.wantRequireMD5 {
				t.Errorf("RequireContentMD5 = %v, want %v", s3Client.RequireContentMD5, tt.wantRequireMD5)
			}
		})
	}
}

func TestEnsureEndpointScheme(t *testing.T) {
	tests := []struct {
		input       string
		expected    string
		schemeAdded bool
	}{
		// Already has scheme - no change
		{"https://example.com", "https://example.com", false},
		{"http://localhost:9000", "http://localhost:9000", false},
		{"http://192.168.1.1:9000", "http://192.168.1.1:9000", false},

		// Local endpoints get http://
		{"localhost:9000", "http://localhost:9000", true},
		{"127.0.0.1:9000", "http://127.0.0.1:9000", true},
		{"192.168.1.100:9000", "http://192.168.1.100:9000", true},
		{"10.0.0.1:9000", "http://10.0.0.1:9000", true},
		{"minio.local:9000", "http://minio.local:9000", true},

		// Cloud endpoints get https:// (THIS IS THE KEY FIX)
		{"abcdef.r2.cloudflarestorage.com", "https://abcdef.r2.cloudflarestorage.com", true},
		{"s3.us-west-000.backblazeb2.com", "https://s3.us-west-000.backblazeb2.com", true},
		{"fly.storage.tigris.dev", "https://fly.storage.tigris.dev", true},
		{"sfo3.digitaloceanspaces.com", "https://sfo3.digitaloceanspaces.com", true},
		{"s3.filebase.com", "https://s3.filebase.com", true},
		{"s3.fr-par.scw.cloud", "https://s3.fr-par.scw.cloud", true},

		// Empty returns empty
		{"", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got, added := litestream.EnsureEndpointScheme(tt.input)
			if got != tt.expected {
				t.Errorf("EnsureEndpointScheme(%q) = %q, want %q", tt.input, got, tt.expected)
			}
			if added != tt.schemeAdded {
				t.Errorf("EnsureEndpointScheme(%q) schemeAdded = %v, want %v", tt.input, added, tt.schemeAdded)
			}
		})
	}
}

// TestS3ProviderDefaults_QueryParamOverrides tests that explicit query parameters
// override provider-specific defaults.
func TestS3ProviderDefaults_QueryParamOverrides(t *testing.T) {
	t.Run("SignPayload_ExplicitFalse", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("s3://mybucket/path?endpoint=https://account123.r2.cloudflarestorage.com&sign-payload=false")
		if err != nil {
			t.Fatal(err)
		}
		s3Client := client.(*s3.ReplicaClient)
		if s3Client.SignPayload != false {
			t.Errorf("SignPayload = %v, want false (explicit override)", s3Client.SignPayload)
		}
	})

	t.Run("ForcePathStyle_ExplicitFalse", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("s3://mybucket/path?endpoint=https://s3.us-west-002.backblazeb2.com&forcePathStyle=false")
		if err != nil {
			t.Fatal(err)
		}
		s3Client := client.(*s3.ReplicaClient)
		if s3Client.ForcePathStyle != false {
			t.Errorf("ForcePathStyle = %v, want false (explicit override)", s3Client.ForcePathStyle)
		}
	})

	t.Run("RequireMD5_ExplicitTrue_Tigris", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("s3://mybucket/path?endpoint=https://fly.storage.tigris.dev&require-content-md5=true")
		if err != nil {
			t.Fatal(err)
		}
		s3Client := client.(*s3.ReplicaClient)
		if s3Client.RequireContentMD5 != true {
			t.Errorf("RequireContentMD5 = %v, want true (explicit override)", s3Client.RequireContentMD5)
		}
	})
}

func TestParseReplicaURL_BareBucketNoTrailingSlash(t *testing.T) {
	tests := []struct {
		name       string
		rawURL     string
		wantScheme string
		wantHost   string
		wantPath   string
	}{
		{name: "S3Bare", rawURL: "s3://mybucket", wantScheme: "s3", wantHost: "mybucket", wantPath: ""},
		{name: "S3TrailingSlash", rawURL: "s3://mybucket/", wantScheme: "s3", wantHost: "mybucket", wantPath: ""},
		{name: "S3DotPath", rawURL: "s3://mybucket/.", wantScheme: "s3", wantHost: "mybucket", wantPath: ""},
		{name: "OSSBare", rawURL: "oss://mybucket", wantScheme: "oss", wantHost: "mybucket", wantPath: ""},
		{name: "OSSTrailingSlash", rawURL: "oss://mybucket/", wantScheme: "oss", wantHost: "mybucket", wantPath: ""},
		{name: "GSBareUnchanged", rawURL: "gs://mybucket", wantScheme: "gs", wantHost: "mybucket", wantPath: "."},
		{name: "ABSBareUnchanged", rawURL: "abs://mycontainer", wantScheme: "abs", wantHost: "mycontainer", wantPath: "."},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme, host, urlPath, err := litestream.ParseReplicaURL(tt.rawURL)
			if err != nil {
				t.Fatalf("ParseReplicaURL(%q) error = %v", tt.rawURL, err)
			}
			if scheme != tt.wantScheme || host != tt.wantHost || urlPath != tt.wantPath {
				t.Fatalf("ParseReplicaURL(%q) = (%q, %q, %q), want (%q, %q, %q)",
					tt.rawURL, scheme, host, urlPath, tt.wantScheme, tt.wantHost, tt.wantPath)
			}
		})
	}

	t.Run("S3BareClientHasEmptyPath", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("s3://mybucket")
		if err != nil {
			t.Fatal(err)
		}
		if got := client.(*s3.ReplicaClient).Path; got != "" {
			t.Fatalf("s3.ReplicaClient.Path = %q, want empty", got)
		}
	})

	t.Run("OSSBareClientHasEmptyPath", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("oss://mybucket")
		if err != nil {
			t.Fatal(err)
		}
		if got := client.(*oss.ReplicaClient).Path; got != "" {
			t.Fatalf("oss.ReplicaClient.Path = %q, want empty", got)
		}
	})
}
