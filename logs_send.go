package viakite

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

// The size limits of one logs request.
const (
	maxLogsBatchBytes = 1 << 20 // about 1 MB of JSON a request
	logsGzipOver      = 8 << 10 // bodies over 8 KB go gzipped
	logsMaxRetries    = 3
)

// LogsError is a logs request that failed for good: its lines are dropped.
type LogsError struct {
	// Status is the HTTP status, or 0 when the request never got an answer.
	Status int
	// Message says what went wrong.
	Message string
	// Lines is how many lines were in the request.
	Lines int

	retryAfter time.Duration
}

func (e *LogsError) Error() string {
	if e.Status == 0 {
		return fmt.Sprintf("viakite: %d log line(s) not sent: %s", e.Lines, e.Message)
	}
	return fmt.Sprintf("viakite: %d log line(s) not sent: %d %s", e.Lines, e.Status, e.Message)
}

// send posts one batch, trying again after a network error, 429 or 5xx up
// to three times, waiting 1, 2 then 4 s, or what Retry-After asks (at most a
// minute). Any other 4xx drops the batch at once.
func (c *logsCore) send(ctx context.Context, batch []json.RawMessage) error {
	body, gzipped, err := encodeLogsBody(batch)
	if err != nil {
		return &LogsError{Message: err.Error(), Lines: len(batch)}
	}
	var last *LogsError
	for attempt := 0; attempt <= logsMaxRetries; attempt++ {
		if attempt > 0 {
			wait := time.Second << (attempt - 1)
			if last.retryAfter > 0 {
				wait = min(last.retryAfter, time.Minute)
			}
			if err := c.cfg.sleep(ctx, wait); err != nil {
				return &LogsError{Message: err.Error(), Lines: len(batch)}
			}
		}
		last = c.post(ctx, body, gzipped, len(batch))
		if last == nil {
			return nil
		}
		if last.Status != 0 && !retryable(last.Status) {
			return last
		}
	}
	return last
}

// encodeLogsBody joins the lines into a JSON array, gzipped when over 8 KB.
func encodeLogsBody(batch []json.RawMessage) ([]byte, bool, error) {
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, line := range batch {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.Write(line)
	}
	buf.WriteByte(']')
	if buf.Len() <= logsGzipOver {
		return buf.Bytes(), false, nil
	}
	var zipped bytes.Buffer
	zw := gzip.NewWriter(&zipped)
	if _, err := zw.Write(buf.Bytes()); err != nil {
		return nil, false, err
	}
	if err := zw.Close(); err != nil {
		return nil, false, err
	}
	return zipped.Bytes(), true, nil
}

// post makes one try.
func (c *logsCore) post(ctx context.Context, body []byte, gzipped bool, lines int) *LogsError {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.endpoint, bytes.NewReader(body))
	if err != nil {
		return &LogsError{Message: err.Error(), Lines: lines}
	}
	req.Header.Set("Authorization", "Bearer "+c.cfg.key)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "viakite-go/"+Version)
	if gzipped {
		req.Header.Set("Content-Encoding", "gzip")
	}
	res, err := c.cfg.httpClient.Do(req)
	if err != nil {
		return &LogsError{Message: "could not reach Viakite: " + err.Error(), Lines: lines}
	}
	defer func() { _ = res.Body.Close() }()
	answer, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		return nil
	}
	e := &LogsError{Status: res.StatusCode, Lines: lines, Message: http.StatusText(res.StatusCode)}
	var shape struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(answer, &shape) == nil && shape.Error.Code != "" {
		e.Message = shape.Error.Code + " " + shape.Error.Message
	}
	if s, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && s > 0 {
		e.retryAfter = time.Duration(s) * time.Second
	}
	return e
}
