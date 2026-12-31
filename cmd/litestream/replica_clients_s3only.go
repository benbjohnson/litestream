//go:build s3only

package main

import (
	"fmt"
	"log/slog"
	"net/url"
	"slices"

	"github.com/benbjohnson/litestream"
)

const s3OnlyBuild = true

var disabledReplicaTypes = []string{"gs", "abs", "sftp", "webdav", "nats", "oss"}

func init() {
	for _, replicaType := range disabledReplicaTypes {
		litestream.RegisterReplicaClientFactory(replicaType, func(string, string, string, url.Values, *url.Userinfo) (litestream.ReplicaClient, error) {
			return nil, disabledReplicaClientError(replicaType)
		})
	}
}

func disabledReplicaClientError(replicaType string) error {
	return fmt.Errorf("replica type %q is not included in this s3only build; rebuild without -tags s3only to enable it", replicaType)
}

// checkReplicaTypeAvailable returns an actionable error when replicaType is
// excluded from this s3only build.
func checkReplicaTypeAvailable(replicaType string) error {
	if slices.Contains(disabledReplicaTypes, replicaType) {
		return disabledReplicaClientError(replicaType)
	}
	return nil
}

// newOptionalReplicaClientFromConfig returns an actionable error when a
// disabled replica client is configured in an s3only build.
func newOptionalReplicaClientFromConfig(replicaType string, _ *ReplicaConfig, _ *litestream.Replica) (litestream.ReplicaClient, error) {
	if err := checkReplicaTypeAvailable(replicaType); err != nil {
		return nil, err
	}
	return nil, unknownReplicaTypeError(replicaType)
}

// logOptionalReplicaClient is a no-op in s3only builds where only file and s3
// replica clients are compiled in.
func logOptionalReplicaClient(_ *slog.Logger, _ litestream.ReplicaClient) bool {
	return false
}
