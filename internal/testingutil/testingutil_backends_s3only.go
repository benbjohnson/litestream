//go:build s3only

package testingutil

import (
	"testing"

	"github.com/benbjohnson/litestream"
)

func newOptionalReplicaClient(tb testing.TB, typ string) litestream.ReplicaClient {
	tb.Helper()
	tb.Fatalf("replica client type %q is not included in s3only build", typ)
	return nil
}

func cleanupOptionalReplicaClient(testing.TB, litestream.ReplicaClient) {}
