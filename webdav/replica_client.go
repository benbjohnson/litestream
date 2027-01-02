package webdav

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path"
	"sort"
	"sync"
	"time"

	"github.com/studio-b12/gowebdav"
	"github.com/superfly/ltx"
	"golang.org/x/sync/errgroup"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/internal"
)

func init() {
	litestream.RegisterReplicaClientFactory("webdav", NewReplicaClientFromURL)
	litestream.RegisterReplicaClientFactory("webdavs", NewReplicaClientFromURL)
}

const ReplicaClientType = "webdav"

const (
	DefaultTimeout = 30 * time.Second

	// metadataConcurrency caps concurrent LTX header reads when listing with
	// useMetadata. It is below S3's 50 because WebDAV servers are often small.
	metadataConcurrency = 10
)

var _ litestream.ReplicaClient = (*ReplicaClient)(nil)

type ReplicaClient struct {
	mu     sync.Mutex
	client *gowebdav.Client
	logger *slog.Logger

	URL      string
	Username string
	Password string
	Path     string
	Timeout  time.Duration
}

func NewReplicaClient() *ReplicaClient {
	return &ReplicaClient{
		logger:  slog.Default().WithGroup(ReplicaClientType),
		Timeout: DefaultTimeout,
	}
}

func (c *ReplicaClient) SetLogger(logger *slog.Logger) {
	c.logger = logger.WithGroup(ReplicaClientType)
}

// NewReplicaClientFromURL creates a new ReplicaClient from URL components.
// This is used by the replica client factory registration.
// URL format: webdav://[user[:password]@]host[:port]/path or webdavs://... (for HTTPS)
func NewReplicaClientFromURL(scheme, host, urlPath string, query url.Values, userinfo *url.Userinfo) (litestream.ReplicaClient, error) {
	client := NewReplicaClient()

	// Determine HTTP or HTTPS based on scheme
	httpScheme := "http"
	if scheme == "webdavs" {
		httpScheme = "https"
	}

	// Extract credentials from userinfo
	if userinfo != nil {
		client.Username = userinfo.Username()
		client.Password, _ = userinfo.Password()
	}

	if host == "" {
		return nil, fmt.Errorf("host required for webdav replica URL")
	}

	client.URL = fmt.Sprintf("%s://%s", httpScheme, host)
	client.Path = urlPath

	return client, nil
}

func (c *ReplicaClient) Type() string {
	return ReplicaClientType
}

func (c *ReplicaClient) Init(ctx context.Context) error {
	_, err := c.init(ctx)
	return err
}

// init initializes the connection and returns the WebDAV client.
func (c *ReplicaClient) init(ctx context.Context) (_ *gowebdav.Client, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.client != nil {
		return c.client, nil
	}

	if c.URL == "" {
		return nil, fmt.Errorf("webdav url required")
	}

	c.client = gowebdav.NewClient(c.URL, c.Username, c.Password)

	c.client.SetTimeout(c.Timeout)

	if err := c.client.Connect(); err != nil {
		c.client = nil
		return nil, fmt.Errorf("webdav: cannot connect to server: %w", err)
	}

	return c.client, nil
}

func (c *ReplicaClient) DeleteAll(ctx context.Context) error {
	client, err := c.init(ctx)
	if err != nil {
		return err
	}

	if err := client.RemoveAll(c.Path); err != nil && !os.IsNotExist(err) && !gowebdav.IsErrNotFound(err) {
		return fmt.Errorf("webdav: cannot delete path %q: %w", c.Path, err)
	}

	internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "DELETE").Inc()

	return nil
}

// LTXFiles returns an iterator over all LTX files on the replica for the given level.
// When useMetadata is true, CreatedAt is read from the LTX header (one ranged GET per file).
func (c *ReplicaClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (_ ltx.FileIterator, err error) {
	client, err := c.init(ctx)
	if err != nil {
		return nil, err
	}

	dir := litestream.LTXLevelDir(c.Path, level)
	files, err := client.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) || gowebdav.IsErrNotFound(err) {
			return ltx.NewFileInfoSliceIterator(nil), nil
		}
		return nil, fmt.Errorf("webdav: cannot read directory %q: %w", dir, err)
	}

	infos := make([]*ltx.FileInfo, 0, len(files))
	for _, fi := range files {
		if fi.IsDir() {
			continue
		}

		minTXID, maxTXID, err := ltx.ParseFilename(path.Base(fi.Name()))
		if err != nil {
			continue
		} else if minTXID < seek {
			continue
		}

		infos = append(infos, &ltx.FileInfo{
			Level:     level,
			MinTXID:   minTXID,
			MaxTXID:   maxTXID,
			Size:      fi.Size(),
			CreatedAt: fi.ModTime().UTC(),
		})
	}

	if useMetadata {
		if err := c.fetchTimestamps(ctx, infos); err != nil {
			return nil, err
		}
	}

	sort.Slice(infos, func(i, j int) bool {
		if infos[i].MinTXID != infos[j].MinTXID {
			return infos[i].MinTXID < infos[j].MinTXID
		}
		return infos[i].MaxTXID < infos[j].MaxTXID
	})

	return ltx.NewFileInfoSliceIterator(infos), nil
}

func (c *ReplicaClient) fetchTimestamps(ctx context.Context, infos []*ltx.FileInfo) error {
	g, groupCtx := errgroup.WithContext(ctx)
	g.SetLimit(metadataConcurrency)

	for _, info := range infos {
		g.Go(func() error {
			if err := groupCtx.Err(); err != nil {
				return err
			}

			hdr, err := litestream.FetchLTXHeader(groupCtx, c, info)
			if err != nil {
				if ctxErr := groupCtx.Err(); ctxErr != nil {
					return ctxErr
				}
				return fmt.Errorf("read ltx header timestamp for level %d file %s: %w", info.Level, ltx.FormatFilename(info.MinTXID, info.MaxTXID), err)
			}
			info.CreatedAt = time.UnixMilli(hdr.Timestamp).UTC()
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

// WriteLTXFile writes an LTX file to the WebDAV server.
//
// WebDAV Upload Strategy:
//
// HTTP chunked transfer encoding with WebDAV is unreliable across common
// servers (Nginx+FastCGI, Lighttpd, Apache+FastCGI), and gowebdav's
// WriteStreamWithLength requires a known Content-Length and a seekable body
// for authentication replay:
//
//   - For seekable inputs (such as the staged local LTX *os.File on the sync
//     path), WriteLTXFile determines the exact remaining length via Seek, peeks
//     the LTX header, and passes a non-closing seekable view directly to
//     WriteStreamWithLength without copying to a temporary file.
//   - For non-seekable streams (such as compaction pipes), WriteLTXFile stages
//     the stream to a temporary file on disk to obtain a seekable reader with a
//     known size before calling WriteStreamWithLength.
//
// gowebdav's WriteStreamWithLength creates parent collections automatically, so
// no separate MkdirAll call is issued before uploading.
//
// References:
//   - https://github.com/studio-b12/gowebdav/issues/35 (chunked encoding issues)
//   - https://github.com/nextcloud/server/issues/7995 (0-byte file bug)
//   - https://evertpot.com/260/ (WebDAV chunked encoding compatibility)
func (c *ReplicaClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, rd io.Reader) (info *ltx.FileInfo, err error) {
	client, err := c.init(ctx)
	if err != nil {
		return nil, err
	}

	filename := litestream.LTXFilePath(c.Path, level, minTXID, maxTXID)

	var body io.Reader
	var size int64
	var timestamp time.Time

	if rs, ok := rd.(io.ReadSeeker); ok {
		if start, err := rs.Seek(0, io.SeekCurrent); err == nil {
			ra, hasReaderAt := rs.(io.ReaderAt)
			if hasReaderAt || start == 0 {
				end, err := rs.Seek(0, io.SeekEnd)
				if err != nil {
					return nil, fmt.Errorf("webdav: cannot determine size of %q: %w", filename, err)
				}
				size = end - start
				if _, err := rs.Seek(start, io.SeekStart); err != nil {
					return nil, fmt.Errorf("webdav: cannot seek %q: %w", filename, err)
				}

				hdr, _, err := ltx.PeekHeader(rs)
				if err != nil {
					return nil, fmt.Errorf("extract timestamp from LTX header: %w", err)
				}
				timestamp = time.UnixMilli(hdr.Timestamp).UTC()

				// Wrap the seekable input so gowebdav's authShim does not close
				// the caller's reader and Seek(0, io.SeekStart) on auth replay
				// rewinds to start.
				if hasReaderAt {
					body = io.NewSectionReader(ra, start, size)
				} else {
					if _, err := rs.Seek(start, io.SeekStart); err != nil {
						return nil, fmt.Errorf("webdav: cannot seek %q: %w", filename, err)
					}
					body = struct{ io.ReadSeeker }{rs}
				}
			}
		}
	}

	if body == nil {
		var buf bytes.Buffer
		teeReader := io.TeeReader(rd, &buf)

		hdr, _, err := ltx.PeekHeader(teeReader)
		if err != nil {
			return nil, fmt.Errorf("extract timestamp from LTX header: %w", err)
		}
		timestamp = time.UnixMilli(hdr.Timestamp).UTC()

		// Stage non-seekable streams to a temporary file to get a seekable
		// reader with known size for Content-Length and auth replay.
		tmpFile, err := os.CreateTemp("", "litestream-webdav-*.ltx")
		if err != nil {
			return nil, fmt.Errorf("webdav: cannot create temp file: %w", err)
		}
		defer func() {
			_ = tmpFile.Close()
			_ = os.Remove(tmpFile.Name())
		}()

		fullReader := io.MultiReader(&buf, rd)

		size, err = io.Copy(tmpFile, fullReader)
		if err != nil {
			return nil, fmt.Errorf("webdav: cannot copy to temp file: %w", err)
		}

		if _, err := tmpFile.Seek(0, io.SeekStart); err != nil {
			return nil, fmt.Errorf("webdav: cannot seek temp file: %w", err)
		}
		body = tmpFile
	}

	// Upload with Content-Length header. gowebdav's WriteStreamWithLength
	// creates parent collections via createParentCollection before PUT.
	if err := client.WriteStreamWithLength(filename, body, size, 0644); err != nil {
		return nil, fmt.Errorf("webdav: cannot write file %q: %w", filename, err)
	}

	internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "PUT").Inc()
	internal.OperationBytesCounterVec.WithLabelValues(ReplicaClientType, "PUT").Add(float64(size))

	return &ltx.FileInfo{
		Level:     level,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Size:      size,
		CreatedAt: timestamp,
	}, nil
}

func (c *ReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (_ io.ReadCloser, err error) {
	client, err := c.init(ctx)
	if err != nil {
		return nil, err
	}

	filename := litestream.LTXFilePath(c.Path, level, minTXID, maxTXID)

	internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "GET").Inc()

	if size > 0 {
		rc, err := client.ReadStreamRange(filename, offset, size)
		if err != nil {
			if os.IsNotExist(err) || gowebdav.IsErrNotFound(err) {
				return nil, os.ErrNotExist
			}
			return nil, fmt.Errorf("webdav: cannot read file %q: %w", filename, err)
		}
		return internal.LimitReadCloser(rc, size), nil
	}

	if offset > 0 {
		rc, err := client.ReadStream(filename)
		if err != nil {
			if os.IsNotExist(err) || gowebdav.IsErrNotFound(err) {
				return nil, os.ErrNotExist
			}
			return nil, fmt.Errorf("webdav: cannot read file %q: %w", filename, err)
		}

		if _, err := io.CopyN(io.Discard, rc, offset); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				_ = rc.Close()
				return io.NopCloser(bytes.NewReader(nil)), nil
			}
			_ = rc.Close()
			return nil, fmt.Errorf("webdav: cannot skip offset in file %q: %w", filename, err)
		}

		return rc, nil
	}

	rc, err := client.ReadStream(filename)
	if err != nil {
		if os.IsNotExist(err) || gowebdav.IsErrNotFound(err) {
			return nil, os.ErrNotExist
		}
		return nil, fmt.Errorf("webdav: cannot read file %q: %w", filename, err)
	}
	return rc, nil
}

func (c *ReplicaClient) DeleteLTXFiles(ctx context.Context, a []*ltx.FileInfo) error {
	client, err := c.init(ctx)
	if err != nil {
		return err
	}

	for _, info := range a {
		filename := litestream.LTXFilePath(c.Path, info.Level, info.MinTXID, info.MaxTXID)

		c.logger.Debug("deleting ltx file", "level", info.Level, "minTXID", info.MinTXID, "maxTXID", info.MaxTXID, "path", filename)

		if err := client.Remove(filename); err != nil && !os.IsNotExist(err) && !gowebdav.IsErrNotFound(err) {
			return fmt.Errorf("webdav: cannot delete ltx file %q: %w", filename, err)
		}
		internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "DELETE").Inc()
	}

	return nil
}
