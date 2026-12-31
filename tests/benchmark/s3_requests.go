package benchmark

import (
	"strings"
)

// S3RequestCounts records S3 HTTP requests observed during a dedicated
// LITESTREAM_S3_DEBUG=request probe, kept separate from timed network runs.
type S3RequestCounts struct {
	Total  int `json:"total"`
	List   int `json:"list"`
	Get    int `json:"get"`
	Put    int `json:"put"`
	Head   int `json:"head"`
	Post   int `json:"post"`
	Delete int `json:"delete"`
}

// ParseS3RequestCounts parses AWS SDK v2 request log lines emitted when
// LITESTREAM_S3_DEBUG=request is enabled.
func ParseS3RequestCounts(logOutput string) S3RequestCounts {
	var counts S3RequestCounts
	for line := range strings.SplitSeq(logOutput, "\n") {
		line = strings.TrimSpace(line)
		if !strings.Contains(line, " HTTP/") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 3 || !strings.HasPrefix(fields[2], "HTTP/") {
			continue
		}
		method := fields[0]
		target := fields[1]
		switch method {
		case "GET":
			counts.Total++
			if isS3ListTarget(target) {
				counts.List++
			} else {
				counts.Get++
			}
		case "PUT":
			counts.Total++
			counts.Put++
		case "HEAD":
			counts.Total++
			counts.Head++
		case "POST":
			counts.Total++
			counts.Post++
		case "DELETE":
			counts.Total++
			counts.Delete++
		}
	}
	return counts
}

func isS3ListTarget(target string) bool {
	_, query, hasQuery := strings.Cut(target, "?")
	if !hasQuery {
		return false
	}
	return strings.Contains(query, "list-type=") ||
		strings.Contains(query, "delimiter=") ||
		strings.Contains(query, "prefix=")
}
