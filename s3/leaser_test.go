package s3

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/benbjohnson/litestream"
)

func TestLeaser_AcquireLease_NewLease(t *testing.T) {
	var putCalled atomic.Bool
	var receivedIfNoneMatch string
	currentETag := `"etag-1"`

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			putCalled.Store(true)
			receivedIfNoneMatch = r.Header.Get("If-None-Match")

			body, _ := io.ReadAll(r.Body)
			r.Body.Close()

			var lease litestream.Lease
			if err := json.Unmarshal(body, &lease); err != nil {
				t.Errorf("failed to unmarshal lock file: %v", err)
			}

			if lease.Generation != 1 {
				t.Errorf("expected generation=1, got %d", lease.Generation)
			}

			w.Header().Set("ETag", currentETag)
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected method: %s", r.Method)
		}
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)
	leaser.TTL = 10 * time.Second

	ctx := context.Background()
	lease, err := leaser.AcquireLease(ctx)
	if err != nil {
		t.Fatalf("AcquireLease() error: %v", err)
	}

	if !putCalled.Load() {
		t.Error("expected PUT to be called")
	}
	if receivedIfNoneMatch != "*" {
		t.Errorf("expected If-None-Match: *, got %q", receivedIfNoneMatch)
	}
	if lease.Generation != 1 {
		t.Errorf("expected generation=1, got %d", lease.Generation)
	}
	if lease.ETag != currentETag {
		t.Errorf("expected ETag=%q, got %q", currentETag, lease.ETag)
	}
	if lease.TTL() < 9*time.Second || lease.TTL() > 10*time.Second {
		t.Errorf("unexpected TTL: %v", lease.TTL())
	}
}

func TestLeaser_AcquireLease_ExpiredLease(t *testing.T) {
	oldETag := `"old-etag"`
	newETag := `"new-etag"`
	var receivedIfMatch string

	expiredLease := litestream.Lease{
		Generation: 5,
		ExpiresAt:  time.Now().Add(-1 * time.Hour),
		Owner:      "previous-owner",
	}
	expiredData, _ := json.Marshal(expiredLease)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			w.Header().Set("ETag", oldETag)
			w.WriteHeader(http.StatusOK)
			w.Write(expiredData)
		case http.MethodPut:
			receivedIfMatch = r.Header.Get("If-Match")
			w.Header().Set("ETag", newETag)
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)
	leaser.TTL = 30 * time.Second

	ctx := context.Background()
	lease, err := leaser.AcquireLease(ctx)
	if err != nil {
		t.Fatalf("AcquireLease() error: %v", err)
	}

	if receivedIfMatch != oldETag {
		t.Errorf("expected If-Match=%q, got %q", oldETag, receivedIfMatch)
	}
	if lease.Generation != 6 {
		t.Errorf("expected generation=6 (previous+1), got %d", lease.Generation)
	}
	if lease.ETag != newETag {
		t.Errorf("expected ETag=%q, got %q", newETag, lease.ETag)
	}
}

func TestLeaser_AcquireLease_ActiveLease(t *testing.T) {
	activeLease := litestream.Lease{
		Generation: 3,
		ExpiresAt:  time.Now().Add(5 * time.Minute),
		Owner:      "active-owner",
	}
	activeData, _ := json.Marshal(activeLease)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			w.Header().Set("ETag", `"active-etag"`)
			w.WriteHeader(http.StatusOK)
			w.Write(activeData)
		case http.MethodPut:
			t.Error("PUT should not be called when lease is active")
		}
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)

	ctx := context.Background()
	_, err := leaser.AcquireLease(ctx)
	if err == nil {
		t.Fatal("expected error for active lease")
	}

	var leaseErr *litestream.LeaseExistsError
	if !errors.As(err, &leaseErr) {
		t.Fatalf("expected *LeaseExistsError, got %T: %v", err, err)
	}
	if leaseErr.Owner != "active-owner" {
		t.Errorf("expected Owner=%q, got %q", "active-owner", leaseErr.Owner)
	}
	if leaseErr.ExpiresAt.IsZero() {
		t.Error("expected non-zero ExpiresAt")
	}
	if leaseErr.ExpiresAt.Before(time.Now()) {
		t.Errorf("expected future ExpiresAt, got %v", leaseErr.ExpiresAt)
	}
}

func TestLeaser_AcquireLease_RaceCondition412(t *testing.T) {
	var getCalls atomic.Int32
	winnerLease := litestream.Lease{
		Generation: 1,
		ExpiresAt:  time.Now().Add(30 * time.Second),
		Owner:      "race-winner",
	}
	winnerData, _ := json.Marshal(winnerLease)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			calls := getCalls.Add(1)
			if calls == 1 {
				w.WriteHeader(http.StatusNotFound)
			} else {
				w.Header().Set("ETag", `"winner-etag"`)
				w.WriteHeader(http.StatusOK)
				w.Write(winnerData)
			}
		case http.MethodPut:
			w.WriteHeader(http.StatusPreconditionFailed)
		}
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)

	ctx := context.Background()
	_, err := leaser.AcquireLease(ctx)
	if err == nil {
		t.Fatal("expected error for 412 response")
	}

	var leaseErr *litestream.LeaseExistsError
	if !errors.As(err, &leaseErr) {
		t.Fatalf("expected *LeaseExistsError, got %T: %v", err, err)
	}
	if leaseErr.Owner != "race-winner" {
		t.Errorf("expected Owner=%q, got %q", "race-winner", leaseErr.Owner)
	}
	if leaseErr.ExpiresAt.IsZero() {
		t.Error("expected non-zero ExpiresAt after re-read")
	}
}

func TestLeaser_RenewLease(t *testing.T) {
	oldETag := `"old-etag"`
	newETag := `"new-etag"`
	var receivedIfMatch string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			receivedIfMatch = r.Header.Get("If-Match")

			body, _ := io.ReadAll(r.Body)
			r.Body.Close()

			var lease litestream.Lease
			if err := json.Unmarshal(body, &lease); err != nil {
				t.Errorf("failed to unmarshal: %v", err)
			}

			if lease.Generation != 5 {
				t.Errorf("expected generation=5, got %d", lease.Generation)
			}

			w.Header().Set("ETag", newETag)
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)
	leaser.TTL = 30 * time.Second

	ctx := context.Background()
	oldLease := &litestream.Lease{
		Generation: 5,
		ExpiresAt:  time.Now().Add(5 * time.Second),
		Owner:      "me",
		ETag:       oldETag,
	}

	newLease, err := leaser.RenewLease(ctx, oldLease)
	if err != nil {
		t.Fatalf("RenewLease() error: %v", err)
	}

	if receivedIfMatch != oldETag {
		t.Errorf("expected If-Match=%q, got %q", oldETag, receivedIfMatch)
	}
	if newLease.Generation != 5 {
		t.Errorf("expected generation=5, got %d", newLease.Generation)
	}
	if newLease.ETag != newETag {
		t.Errorf("expected ETag=%q, got %q", newETag, newLease.ETag)
	}
	if newLease.TTL() < 29*time.Second {
		t.Errorf("expected TTL ~30s, got %v", newLease.TTL())
	}
}

func TestLeaser_HetznerConditionalPut(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("If-Match"); got != "old" && got != "next" {
			t.Errorf("expected bare ETag, got %q", got)
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		w.Header().Set("ETag", `"next"`)
	}))
	defer server.Close()

	// Keep the HTTP transport pointed at the test server while selecting the Hetzner preset.
	client := newTestLeaseClient(t, server.URL)
	client.Endpoint = "https://nbg1.your-objectstorage.com:443"
	l, err := client.NewLeaser(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	renewed, err := l.RenewLease(t.Context(), &litestream.Lease{ETag: `"old"`})
	if err != nil {
		t.Fatal(err)
	}
	if renewed.ETag != `"next"` {
		t.Fatalf("unexpected response ETag: %q", renewed.ETag)
	}
	if err := l.ReleaseLease(t.Context(), renewed); err != nil {
		t.Fatal(err)
	}
}

func TestLeaser_RenewLease_LostLease(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			w.WriteHeader(http.StatusPreconditionFailed)
		}
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)

	ctx := context.Background()
	oldLease := &litestream.Lease{
		Generation: 5,
		ExpiresAt:  time.Now().Add(5 * time.Second),
		Owner:      "me",
		ETag:       `"stale-etag"`,
	}

	_, err := leaser.RenewLease(ctx, oldLease)
	if err != litestream.ErrLeaseNotHeld {
		t.Errorf("expected ErrLeaseNotHeld, got %v", err)
	}
}

func TestLeaser_RenewLease_NilLease(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("no request should be made for nil lease")
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)

	ctx := context.Background()
	_, err := leaser.RenewLease(ctx, nil)
	if !errors.Is(err, ErrLeaseRequired) {
		t.Errorf("expected ErrLeaseRequired for nil lease, got %v", err)
	}
}

func TestLeaser_RenewLease_EmptyETag(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("no request should be made for empty ETag")
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)

	ctx := context.Background()
	lease := &litestream.Lease{
		Generation: 5,
		ExpiresAt:  time.Now().Add(5 * time.Second),
		Owner:      "me",
		ETag:       "",
	}
	_, err := leaser.RenewLease(ctx, lease)
	if !errors.Is(err, ErrLeaseETagRequired) {
		t.Errorf("expected ErrLeaseETagRequired for empty ETag, got %v", err)
	}
}

func TestLeaser_ReleaseLease(t *testing.T) {
	type capturedPut struct {
		ifMatch     string
		ifNoneMatch string
		lease       litestream.Lease
		err         error
	}
	capturedCh := make(chan capturedPut, 1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			req := capturedPut{
				ifMatch:     r.Header.Get("If-Match"),
				ifNoneMatch: r.Header.Get("If-None-Match"),
			}

			body, err := io.ReadAll(r.Body)
			r.Body.Close()
			if err != nil {
				req.err = err
			} else if err := json.Unmarshal(body, &req.lease); err != nil {
				req.err = err
			}
			capturedCh <- req

			w.Header().Set("ETag", `"released-etag"`)
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected method: %s", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)

	ctx := context.Background()
	lease := &litestream.Lease{
		Generation: 5,
		ExpiresAt:  time.Now().Add(5 * time.Minute),
		Owner:      "me",
		ETag:       `"my-etag"`,
	}

	err := leaser.ReleaseLease(ctx, lease)
	if err != nil {
		t.Fatalf("ReleaseLease() error: %v", err)
	}

	var got capturedPut
	select {
	case got = <-capturedCh:
	default:
		t.Fatal("expected PUT to be called")
	}
	if got.err != nil {
		t.Fatalf("failed to capture PUT body: %v", got.err)
	}
	if got.ifMatch != `"my-etag"` {
		t.Errorf("expected If-Match=%q, got %q", `"my-etag"`, got.ifMatch)
	}
	if got.ifNoneMatch != "" {
		t.Errorf("expected empty If-None-Match, got %q", got.ifNoneMatch)
	}
	if got.lease.Generation != 5 {
		t.Errorf("expected generation=5, got %d", got.lease.Generation)
	}
	if got.lease.Owner != "me" {
		t.Errorf("expected owner=%q, got %q", "me", got.lease.Owner)
	}
	if !got.lease.IsExpired() {
		t.Errorf("expected released lease to be immediately expired, got ExpiresAt=%v", got.lease.ExpiresAt)
	}
	if !got.lease.ExpiresAt.Equal(time.Unix(0, 0).UTC()) {
		t.Errorf("expected ExpiresAt=%v, got %v", time.Unix(0, 0).UTC(), got.lease.ExpiresAt)
	}
}

func TestLeaser_ReleaseLease_StaleETag(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			w.WriteHeader(http.StatusPreconditionFailed)
		} else {
			t.Errorf("unexpected method: %s", r.Method)
		}
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)

	ctx := context.Background()
	lease := &litestream.Lease{
		Generation: 5,
		ExpiresAt:  time.Now().Add(5 * time.Minute),
		Owner:      "me",
		ETag:       `"stale-etag"`,
	}

	err := leaser.ReleaseLease(ctx, lease)
	if !errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Errorf("expected ErrLeaseNotHeld for stale ETag, got %v", err)
	}
}

func TestLeaser_ReleaseLease_Conflict409(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "XMLBody", body: `<Error><Code>ConditionalRequestConflict</Code></Error>`},
		{name: "EmptyBody", body: ``},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					w.WriteHeader(http.StatusConflict)
					if tt.body != "" {
						_, _ = w.Write([]byte(tt.body))
					}
				} else {
					t.Errorf("unexpected method: %s", r.Method)
				}
			}))
			defer server.Close()

			leaser := newTestLeaser(t, server.URL)

			ctx := context.Background()
			lease := &litestream.Lease{
				Generation: 5,
				ExpiresAt:  time.Now().Add(5 * time.Minute),
				Owner:      "me",
				ETag:       `"my-etag"`,
			}

			err := leaser.ReleaseLease(ctx, lease)
			if !errors.Is(err, litestream.ErrLeaseNotHeld) {
				t.Errorf("expected ErrLeaseNotHeld for 409 conflict, got %v", err)
			}
		})
	}
}

func TestLeaser_ReleaseLease_AlreadyDeleted(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code></Error>`))
		} else {
			t.Errorf("unexpected method: %s", r.Method)
		}
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)

	ctx := context.Background()
	lease := &litestream.Lease{
		Generation: 5,
		ExpiresAt:  time.Now().Add(5 * time.Minute),
		Owner:      "me",
		ETag:       `"my-etag"`,
	}

	err := leaser.ReleaseLease(ctx, lease)
	if !errors.Is(err, ErrLeaseAlreadyReleased) {
		t.Fatalf("expected ErrLeaseAlreadyReleased, got %v", err)
	}
}

func TestLeaser_AcquireLease_Conflict409(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "XMLBody", body: `<Error><Code>ConditionalRequestConflict</Code></Error>`},
		{name: "EmptyBody", body: ``},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var getCalls atomic.Int32
			winnerLease := litestream.Lease{
				Generation: 1,
				ExpiresAt:  time.Now().Add(30 * time.Second),
				Owner:      "conflict-winner",
			}
			winnerData, _ := json.Marshal(winnerLease)

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodGet:
					if getCalls.Add(1) == 1 {
						w.WriteHeader(http.StatusNotFound)
					} else {
						w.Header().Set("ETag", `"winner-etag"`)
						w.WriteHeader(http.StatusOK)
						w.Write(winnerData)
					}
				case http.MethodPut:
					w.WriteHeader(http.StatusConflict)
					if tt.body != "" {
						_, _ = w.Write([]byte(tt.body))
					}
				}
			}))
			defer server.Close()

			leaser := newTestLeaser(t, server.URL)

			_, err := leaser.AcquireLease(context.Background())
			var leaseErr *litestream.LeaseExistsError
			if !errors.As(err, &leaseErr) {
				t.Fatalf("expected *LeaseExistsError, got %T: %v", err, err)
			}
			if leaseErr.Owner != "conflict-winner" {
				t.Errorf("expected Owner=%q, got %q", "conflict-winner", leaseErr.Owner)
			}
		})
	}
}

func TestLeaser_RenewLease_Conflict409(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "XMLBody", body: `<Error><Code>ConditionalRequestConflict</Code></Error>`},
		{name: "EmptyBody", body: ``},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					w.WriteHeader(http.StatusConflict)
					if tt.body != "" {
						_, _ = w.Write([]byte(tt.body))
					}
				}
			}))
			defer server.Close()

			leaser := newTestLeaser(t, server.URL)
			oldLease := &litestream.Lease{
				Generation: 5,
				ExpiresAt:  time.Now().Add(5 * time.Second),
				Owner:      "me",
				ETag:       `"my-etag"`,
			}

			_, err := leaser.RenewLease(context.Background(), oldLease)
			if !errors.Is(err, litestream.ErrLeaseNotHeld) {
				t.Errorf("expected ErrLeaseNotHeld for 409 conflict, got %v", err)
			}
		})
	}
}

func TestLeaser_Conflict409_NonConditionErrorPreserved(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`<Error><Code>ObjectLockedByBucketPolicy</Code><Message>object locked by bucket policy</Message></Error>`))
		}
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)
	held := &litestream.Lease{
		Generation: 5,
		ExpiresAt:  time.Now().Add(5 * time.Minute),
		Owner:      "me",
		ETag:       `"my-etag"`,
	}

	if _, err := leaser.AcquireLease(context.Background()); err == nil {
		t.Fatal("AcquireLease() expected error for ObjectLockedByBucketPolicy")
	} else if _, ok := errors.AsType[*litestream.LeaseExistsError](err); ok {
		t.Fatalf("AcquireLease() must not map ObjectLockedByBucketPolicy to LeaseExistsError: %v", err)
	}

	if _, err := leaser.RenewLease(context.Background(), held); err == nil {
		t.Fatal("RenewLease() expected error for ObjectLockedByBucketPolicy")
	} else if errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Fatalf("RenewLease() must not map ObjectLockedByBucketPolicy to ErrLeaseNotHeld: %v", err)
	}

	if err := leaser.ReleaseLease(context.Background(), held); err == nil {
		t.Fatal("ReleaseLease() expected error for ObjectLockedByBucketPolicy")
	} else if errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Fatalf("ReleaseLease() must not map ObjectLockedByBucketPolicy to ErrLeaseNotHeld: %v", err)
	}
}

func TestLeaser_ReleaseThenReacquire(t *testing.T) {
	var mu sync.Mutex
	var storedBody []byte
	var storedETag string
	var etagSeq int
	var deleteCalls atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		switch r.Method {
		case http.MethodGet:
			if storedETag == "" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", storedETag)
			w.WriteHeader(http.StatusOK)
			w.Write(storedBody)
		case http.MethodPut:
			if r.Header.Get("If-None-Match") == "*" && storedETag != "" {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			if ifMatch := r.Header.Get("If-Match"); ifMatch != "" {
				if storedETag == "" {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if ifMatch != storedETag {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
			}
			body, _ := io.ReadAll(r.Body)
			r.Body.Close()
			etagSeq++
			storedBody = body
			storedETag = `"etag-` + string(rune('0'+etagSeq)) + `"`
			w.Header().Set("ETag", storedETag)
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			// Simulate MinIO RELEASE.2025-09-07: silently ignores If-Match on DELETE.
			deleteCalls.Add(1)
			storedBody = nil
			storedETag = ""
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer server.Close()

	ctx := context.Background()

	leaserA := newTestLeaser(t, server.URL)
	leaserA.Owner = "holder-A"
	leaserA.TTL = 30 * time.Second

	leaseA, err := leaserA.AcquireLease(ctx)
	if err != nil {
		t.Fatalf("holder A AcquireLease() error: %v", err)
	}
	if leaseA.Generation != 1 {
		t.Fatalf("holder A generation=%d, want 1", leaseA.Generation)
	}

	if err := leaserA.ReleaseLease(ctx, leaseA); err != nil {
		t.Fatalf("holder A ReleaseLease() error: %v", err)
	}
	if deleteCalls.Load() != 0 {
		t.Fatalf("expected 0 DELETE calls, got %d", deleteCalls.Load())
	}

	// Re-releasing or renewing with the old ETag must fail with ErrLeaseNotHeld.
	if err := leaserA.ReleaseLease(ctx, leaseA); !errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Fatalf("second ReleaseLease() error=%v, want ErrLeaseNotHeld", err)
	}
	if _, err := leaserA.RenewLease(ctx, leaseA); !errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Fatalf("RenewLease() after release error=%v, want ErrLeaseNotHeld", err)
	}

	// Holder B can immediately acquire the released lease with incremented generation.
	leaserB := newTestLeaser(t, server.URL)
	leaserB.Owner = "holder-B"
	leaserB.TTL = 30 * time.Second

	leaseB, err := leaserB.AcquireLease(ctx)
	if err != nil {
		t.Fatalf("holder B AcquireLease() error: %v", err)
	}
	if leaseB.Generation != 2 {
		t.Fatalf("holder B generation=%d, want 2", leaseB.Generation)
	}
	if leaseB.Owner != "holder-B" {
		t.Fatalf("holder B owner=%q, want holder-B", leaseB.Owner)
	}
}

func TestLeaser_ReleaseLease_GracefulShutdownRace_IgnoreDeleteIfMatch(t *testing.T) {
	var mu sync.Mutex
	var storedBody []byte
	var storedETag string
	var etagSeq int
	var deleteCalls atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		switch r.Method {
		case http.MethodGet:
			if storedETag == "" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", storedETag)
			w.WriteHeader(http.StatusOK)
			w.Write(storedBody)
		case http.MethodPut:
			if r.Header.Get("If-None-Match") == "*" && storedETag != "" {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			if ifMatch := r.Header.Get("If-Match"); ifMatch != "" {
				if storedETag == "" {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if ifMatch != storedETag {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
			}
			body, _ := io.ReadAll(r.Body)
			r.Body.Close()
			etagSeq++
			storedBody = body
			storedETag = `"etag-` + string(rune('0'+etagSeq)) + `"`
			w.Header().Set("ETag", storedETag)
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			// Simulate MinIO RELEASE.2025-09-07: ignores If-Match on DELETE.
			deleteCalls.Add(1)
			storedBody = nil
			storedETag = ""
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer server.Close()

	ctx := context.Background()

	leaserA := newTestLeaser(t, server.URL)
	leaserA.Owner = "holder-A"
	leaserA.TTL = 50 * time.Millisecond

	leaseA, err := leaserA.AcquireLease(ctx)
	if err != nil {
		t.Fatalf("holder A AcquireLease() error: %v", err)
	}

	// Wait until holder A's lease expires.
	time.Sleep(80 * time.Millisecond)

	// Holder B acquires the expired lease.
	leaserB := newTestLeaser(t, server.URL)
	leaserB.Owner = "holder-B"
	leaserB.TTL = 30 * time.Second

	leaseB, err := leaserB.AcquireLease(ctx)
	if err != nil {
		t.Fatalf("holder B AcquireLease() error: %v", err)
	}

	// Holder A attempts to release with its stale ETag (graceful shutdown race).
	err = leaserA.ReleaseLease(ctx, leaseA)
	if !errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Fatalf("holder A ReleaseLease() error=%v, want ErrLeaseNotHeld", err)
	}
	if deleteCalls.Load() != 0 {
		t.Fatalf("expected 0 DELETE calls, got %d", deleteCalls.Load())
	}

	// Holder B's lease must still be intact, blocking holder C.
	leaserC := newTestLeaser(t, server.URL)
	leaserC.Owner = "holder-C"
	leaserC.TTL = 30 * time.Second

	_, err = leaserC.AcquireLease(ctx)
	var leaseErr *litestream.LeaseExistsError
	if !errors.As(err, &leaseErr) {
		t.Fatalf("holder C AcquireLease() error=%v, want *LeaseExistsError", err)
	}
	if leaseErr.Owner != "holder-B" {
		t.Fatalf("expected lock owner holder-B, got %q", leaseErr.Owner)
	}

	// Holder B can still renew its lease cleanly.
	renewedB, err := leaserB.RenewLease(ctx, leaseB)
	if err != nil {
		t.Fatalf("holder B RenewLease() error: %v", err)
	}
	if renewedB.Generation != leaseB.Generation {
		t.Fatalf("holder B renewed generation=%d, want %d", renewedB.Generation, leaseB.Generation)
	}
}

func TestLeaser_ReleaseLease_NilLease(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("no request should be made for nil lease")
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)

	ctx := context.Background()
	err := leaser.ReleaseLease(ctx, nil)
	if !errors.Is(err, ErrLeaseRequired) {
		t.Errorf("expected ErrLeaseRequired for nil lease, got %v", err)
	}
}

func TestLeaser_ReleaseLease_EmptyETag(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("no request should be made for empty ETag")
	}))
	defer server.Close()

	leaser := newTestLeaser(t, server.URL)

	ctx := context.Background()
	lease := &litestream.Lease{
		Generation: 5,
		ExpiresAt:  time.Now().Add(5 * time.Minute),
		Owner:      "me",
		ETag:       "",
	}
	err := leaser.ReleaseLease(ctx, lease)
	if !errors.Is(err, ErrLeaseETagRequired) {
		t.Errorf("expected ErrLeaseETagRequired for empty ETag, got %v", err)
	}
}

func TestLeaser_ConcurrentAcquisition(t *testing.T) {
	var mu sync.Mutex
	var leaseHolder string
	currentETag := ""
	etagCounter := 0

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		switch r.Method {
		case http.MethodGet:
			if leaseHolder == "" {
				w.WriteHeader(http.StatusNotFound)
			} else {
				lease := litestream.Lease{
					Generation: 1,
					ExpiresAt:  time.Now().Add(30 * time.Second),
					Owner:      leaseHolder,
				}
				data, _ := json.Marshal(lease)
				w.Header().Set("ETag", currentETag)
				w.WriteHeader(http.StatusOK)
				w.Write(data)
			}
		case http.MethodPut:
			ifNoneMatch := r.Header.Get("If-None-Match")
			ifMatch := r.Header.Get("If-Match")

			if ifNoneMatch == "*" && leaseHolder != "" {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			if ifMatch != "" && ifMatch != currentETag {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}

			body, _ := io.ReadAll(r.Body)
			r.Body.Close()
			var lease litestream.Lease
			json.Unmarshal(body, &lease)

			leaseHolder = lease.Owner
			etagCounter++
			currentETag = `"etag-` + string(rune('0'+etagCounter)) + `"`

			w.Header().Set("ETag", currentETag)
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer server.Close()

	const numClients = 10
	var wg sync.WaitGroup
	var successCount atomic.Int32
	var failCount atomic.Int32

	for i := range numClients {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			leaser := newTestLeaser(t, server.URL)
			leaser.Owner = string(rune('A' + id))

			ctx := context.Background()
			_, err := leaser.AcquireLease(ctx)
			if err == nil {
				successCount.Add(1)
			} else {
				failCount.Add(1)
			}
		}(i)
	}

	wg.Wait()

	if successCount.Load() != 1 {
		t.Errorf("expected exactly 1 successful acquisition, got %d", successCount.Load())
	}
	if failCount.Load() != numClients-1 {
		t.Errorf("expected %d failures, got %d", numClients-1, failCount.Load())
	}
}

func TestLeaser_LockKey(t *testing.T) {
	tests := []struct {
		name    string
		path    string
		wantKey string
	}{
		{
			name:    "EmptyPath",
			path:    "",
			wantKey: "lock.json",
		},
		{
			name:    "SimplePath",
			path:    "replica",
			wantKey: "replica/lock.json",
		},
		{
			name:    "NestedPath",
			path:    "my/db/replica",
			wantKey: "my/db/replica/lock.json",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			leaser := NewLeaser()
			leaser.Path = tt.path

			if got := leaser.lockKey(); got != tt.wantKey {
				t.Errorf("lockKey() = %q, want %q", got, tt.wantKey)
			}
		})
	}
}

func TestLeaser_Type(t *testing.T) {
	leaser := NewLeaser()

	if got := leaser.Type(); got != "s3" {
		t.Errorf("Type() = %q, want %q", got, "s3")
	}
}

func TestReplicaClient_NewLeaser(t *testing.T) {
	client := NewReplicaClient()
	client.Bucket = "test-bucket"
	client.Path = "test-path"
	client.Region = "us-east-1"
	client.Endpoint = "http://127.0.0.1:1"
	client.ForcePathStyle = true
	client.AccessKeyID = "test-access-key"
	client.SecretAccessKey = "test-secret-key"

	leaser, err := client.NewLeaser(t.Context())
	if err != nil {
		t.Fatalf("NewLeaser() error: %v", err)
	}
	if leaser.Bucket != client.Bucket {
		t.Fatalf("leaser.Bucket=%q, want %q", leaser.Bucket, client.Bucket)
	}
	if leaser.Path != client.Path {
		t.Fatalf("leaser.Path=%q, want %q", leaser.Path, client.Path)
	}
	if leaser.Client() == nil {
		t.Fatal("expected leaser client")
	}
}

func newTestLeaseClient(t *testing.T, serverURL string) *ReplicaClient {
	t.Helper()

	client := NewReplicaClient()
	client.Bucket = "test-bucket"
	client.Path = "test-path"
	client.Region = "us-east-1"
	client.Endpoint = serverURL
	client.ForcePathStyle = true
	client.AccessKeyID = "test-access-key"
	client.SecretAccessKey = "test-secret-key"

	ctx := context.Background()
	if err := client.Init(ctx); err != nil {
		t.Fatalf("Init() error: %v", err)
	}

	return client
}

func newTestLeaser(t *testing.T, serverURL string) *Leaser {
	t.Helper()
	client := newTestLeaseClient(t, serverURL)
	leaser := NewLeaser()
	leaser.Bucket = client.Bucket
	leaser.Path = client.Path
	leaser.SetClient(client.s3)
	leaser.logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	return leaser
}
