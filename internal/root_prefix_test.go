package internal_test

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/internal"
)

func TestLTXObjectKey(t *testing.T) {
	tests := []struct {
		level    int
		filename string
		want     string
	}{
		{0, "00000001-00000001.ltx", "backups/0000/00000001-00000001.ltx"},
		{1, "00000001-00000010.ltx", "backups/0001/00000001-00000010.ltx"},
		{15, "00000001-000000ff.ltx", "backups/000f/00000001-000000ff.ltx"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			got := internal.LTXObjectKey("backups/", tt.level, tt.filename)
			if got != tt.want {
				t.Errorf("LTXObjectKey(backups/, %d, %q) = %q, want %q", tt.level, tt.filename, got, tt.want)
			}
		})
	}
}

func TestIsRootLTXKey(t *testing.T) {
	tests := []struct {
		name       string
		rootPrefix string
		key        string
		want       bool
	}{
		{name: "CleanRootL0", rootPrefix: "", key: "0000/0000000000000001-0000000000000001.ltx", want: true},
		{name: "CleanRootL9", rootPrefix: "", key: "0009/0000000000000001-0000000000000001.ltx", want: true},
		{name: "LegacyDotL0", rootPrefix: "./", key: "./0000/0000000000000001-0000000000000001.ltx", want: true},
		{name: "LegacySlashL1", rootPrefix: "/", key: "/0001/0000000000000001-0000000000000005.ltx", want: true},
		{name: "WrongPrefix", rootPrefix: "", key: "./0000/0000000000000001-0000000000000001.ltx", want: false},
		{name: "LevelOutOfRange", rootPrefix: "", key: "000a/0000000000000001-0000000000000001.ltx", want: false},
		{name: "NestedSubdir", rootPrefix: "", key: "0000/sub/0000000000000001-0000000000000001.ltx", want: false},
		{name: "NonLTXFile", rootPrefix: "", key: "0000/readme.txt", want: false},
		{name: "NoSlash", rootPrefix: "", key: "0000-readme.txt", want: false},
		{name: "UpperHexRejected", rootPrefix: "", key: "000A/0000000000000001-0000000000000001.ltx", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := internal.IsRootLTXKey(tt.rootPrefix, tt.key, litestream.SnapshotLevel); got != tt.want {
				t.Fatalf("IsRootLTXKey(%q, %q) = %v, want %v", tt.rootPrefix, tt.key, got, tt.want)
			}
		})
	}
}

func TestResolveRootPrefix(t *testing.T) {
	makeListFunc := func(keys []string, calls *[]string) internal.ListKeysFunc {
		sorted := slices.Clone(keys)
		slices.Sort(sorted)
		return func(_ context.Context, prefix string, maxKeys int32, fn func(key string) bool) error {
			if calls != nil {
				*calls = append(*calls, prefix)
			}
			var count int32
			for _, k := range sorted {
				if !strings.HasPrefix(k, prefix) {
					continue
				}
				if !fn(k) {
					return nil
				}
				count++
				if maxKeys > 0 && count >= maxKeys {
					return nil
				}
			}
			return nil
		}
	}

	t.Run("EmptyBucketUsesCleanRootWithThreeProbes", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&buf, nil))
		var calls []string

		got, err := internal.ResolveRootPrefix(context.Background(), logger, "s3", "mybucket", litestream.SnapshotLevel, makeListFunc(nil, &calls))
		if err != nil {
			t.Fatal(err)
		}
		if got != "" {
			t.Fatalf("prefix = %q, want empty", got)
		}
		if buf.Len() != 0 {
			t.Fatalf("unexpected warning: %s", buf.String())
		}
		if want := []string{"000", "./", "/000"}; !slices.Equal(calls, want) {
			t.Fatalf("probe prefixes = %v, want %v", calls, want)
		}
	})

	t.Run("ExistingCleanRoot", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&buf, nil))
		keys := []string{"0000/0000000000000001-0000000000000001.ltx"}

		got, err := internal.ResolveRootPrefix(context.Background(), logger, "s3", "mybucket", litestream.SnapshotLevel, makeListFunc(keys, nil))
		if err != nil {
			t.Fatal(err)
		}
		if got != "" {
			t.Fatalf("prefix = %q, want empty", got)
		}
		if buf.Len() != 0 {
			t.Fatalf("unexpected warning: %s", buf.String())
		}
	})

	t.Run("LegacyDotPreservedWithWarning", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&buf, nil))
		keys := []string{"./0000/0000000000000001-0000000000000001.ltx"}

		got, err := internal.ResolveRootPrefix(context.Background(), logger, "s3", "mybucket", litestream.SnapshotLevel, makeListFunc(keys, nil))
		if err != nil {
			t.Fatal(err)
		}
		if got != "./" {
			t.Fatalf("prefix = %q, want %q", got, "./")
		}
		if out := buf.String(); !strings.Contains(out, "level=WARN") || !strings.Contains(out, "legacy root replica prefix detected") {
			t.Fatalf("expected warning log, got %q", out)
		}
	})

	t.Run("LegacySlashPreservedWithWarning", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&buf, nil))
		keys := []string{"/0009/0000000000000001-0000000000000001.ltx"}

		got, err := internal.ResolveRootPrefix(context.Background(), logger, "s3", "mybucket", litestream.SnapshotLevel, makeListFunc(keys, nil))
		if err != nil {
			t.Fatal(err)
		}
		if got != "/" {
			t.Fatalf("prefix = %q, want %q", got, "/")
		}
		if out := buf.String(); !strings.Contains(out, "level=WARN") {
			t.Fatalf("expected warning log, got %q", out)
		}
	})

	t.Run("UnrelatedObjectsIgnoredAndFallbackFindsLegacyLTX", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&buf, nil))
		keys := []string{
			"000-readme.txt",
			"./.keep",
			"./0009/0000000000000001-0000000000000001.ltx",
			"/notes.txt",
		}

		got, err := internal.ResolveRootPrefix(context.Background(), logger, "s3", "mybucket", litestream.SnapshotLevel, makeListFunc(keys, nil))
		if err != nil {
			t.Fatal(err)
		}
		if got != "./" {
			t.Fatalf("prefix = %q, want %q", got, "./")
		}
	})

	t.Run("MultipleLayoutsReturnsError", func(t *testing.T) {
		keys := []string{
			"0000/0000000000000001-0000000000000001.ltx",
			"./0000/0000000000000001-0000000000000001.ltx",
		}

		_, err := internal.ResolveRootPrefix(context.Background(), nil, "s3", "mybucket", litestream.SnapshotLevel, makeListFunc(keys, nil))
		if err == nil {
			t.Fatal("expected error for multiple root replica prefixes")
		}
		if !strings.Contains(err.Error(), "multiple root replica prefixes") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	for _, tt := range []struct {
		name       string
		keys       []string
		allowed    []string
		want       string
		wantDenied bool
	}{
		{name: "SlashOnlyExisting", allowed: []string{"/"}, keys: []string{"/0009/0000000000000001-0000000000000001.ltx"}, want: "/"},
		{name: "SlashOnlyEmpty", allowed: []string{"/"}, want: "/"},
		{name: "AllDenied", wantDenied: true},
		{name: "TwoEmptyLayoutsWithDeniedProbe", allowed: []string{"./", "/"}, wantDenied: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			list := makeListFunc(tt.keys, nil)
			got, err := internal.ResolveRootPrefix(t.Context(), nil, "s3", "bucket", litestream.SnapshotLevel, func(ctx context.Context, prefix string, maxKeys int32, fn func(string) bool) error {
				for _, allowed := range tt.allowed {
					if strings.HasPrefix(prefix, allowed) {
						return list(ctx, prefix, maxKeys, fn)
					}
				}
				return fs.ErrPermission
			})
			if tt.wantDenied {
				if !errors.Is(err, fs.ErrPermission) {
					t.Fatalf("error = %v, want permission denied", err)
				}
			} else if err != nil || got != tt.want {
				t.Fatalf("prefix = %q, err = %v, want %q", got, err, tt.want)
			}
		})
	}

	t.Run("CacheFollowsBucketAndExplicitPath", func(t *testing.T) {
		var resolver internal.RootPrefixResolver
		list := makeListFunc([]string{"/0000/0000000000000001-0000000000000001.ltx"}, nil)
		for _, tt := range []struct {
			bucket, path, want string
			list               internal.ListKeysFunc
		}{
			{"first", "", "/", list},
			{"first", "named", "named/", nil},
			{"first", "", "/", nil},
			{"second", "", "", makeListFunc(nil, nil)},
		} {
			got, err := resolver.Resolve(t.Context(), tt.path, nil, "s3", tt.bucket, litestream.SnapshotLevel, tt.list)
			if got != tt.want || err != nil {
				t.Fatalf("bucket %q path %q: prefix = %q, err = %v, want %q", tt.bucket, tt.path, got, err, tt.want)
			}
		}
	})

	t.Run("ConcurrentProbeRespectsContextCancellation", func(t *testing.T) {
		var resolver internal.RootPrefixResolver
		probeStarted := make(chan struct{})
		releaseProbe := make(chan struct{})
		var once sync.Once

		list := func(context.Context, string, int32, func(string) bool) error {
			once.Do(func() {
				close(probeStarted)
				<-releaseProbe
			})
			return nil
		}

		firstDone := make(chan error, 1)
		go func() {
			_, err := resolver.Resolve(context.Background(), "", nil, "s3", "mybucket", litestream.SnapshotLevel, list)
			firstDone <- err
		}()

		<-probeStarted

		cancelCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := resolver.Resolve(cancelCtx, "", nil, "s3", "mybucket", litestream.SnapshotLevel, list)
		if !errors.Is(err, context.DeadlineExceeded) {
			close(releaseProbe)
			t.Fatalf("second caller err = %v, want context.DeadlineExceeded", err)
		}

		close(releaseProbe)
		if err := <-firstDone; err != nil {
			t.Fatalf("first caller err = %v", err)
		}
	})

	t.Run("ListErrorPropagates", func(t *testing.T) {
		wantErr := errors.New("access denied")
		_, err := internal.ResolveRootPrefix(context.Background(), nil, "s3", "mybucket", litestream.SnapshotLevel, func(context.Context, string, int32, func(string) bool) error {
			return wantErr
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
	})

	t.Run("InvalidateDuringInFlightProbeDoesNotCacheStalePrefix", func(t *testing.T) {
		var resolver internal.RootPrefixResolver
		probeStarted := make(chan struct{})
		releaseProbe := make(chan struct{})
		var once sync.Once

		staleList := makeListFunc([]string{"./0000/0000000000000001-0000000000000001.ltx"}, nil)
		blockingList := func(ctx context.Context, prefix string, maxKeys int32, fn func(string) bool) error {
			once.Do(func() {
				close(probeStarted)
				<-releaseProbe
			})
			return staleList(ctx, prefix, maxKeys, fn)
		}

		firstPrefixCh := make(chan string, 1)
		firstErrCh := make(chan error, 1)
		go func() {
			p, err := resolver.Resolve(context.Background(), "", nil, "s3", "mybucket", litestream.SnapshotLevel, blockingList)
			firstPrefixCh <- p
			firstErrCh <- err
		}()

		<-probeStarted
		// Simulate DeleteAll invalidating the cache while the earlier probe is in flight.
		resolver.Invalidate()
		close(releaseProbe)

		if err := <-firstErrCh; err != nil {
			t.Fatalf("first Resolve() err = %v", err)
		}
		if got := <-firstPrefixCh; got != "./" {
			t.Fatalf("first Resolve() prefix = %q, want %q", got, "./")
		}

		// Subsequent Resolve after invalidation must re-probe and observe the empty bucket ("").
		var freshCalls []string
		got, err := resolver.Resolve(context.Background(), "", nil, "s3", "mybucket", litestream.SnapshotLevel, makeListFunc(nil, &freshCalls))
		if err != nil {
			t.Fatalf("second Resolve() err = %v", err)
		}
		if got != "" {
			t.Fatalf("second Resolve() prefix = %q, want empty string after invalidation", got)
		}
		if len(freshCalls) == 0 {
			t.Fatal("expected second Resolve() to re-probe after concurrent Invalidate()")
		}
	})
}
