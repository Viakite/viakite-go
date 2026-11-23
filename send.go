package viakite

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"strconv"
	"time"
)

// Error is a request that failed for good.
type Error struct {
	// Status is the HTTP status, or 0 when the request never got an answer.
	Status int
	// Code is the API's error code, such as "unauthorized", when it sent one.
	Code string
	// Message says what went wrong.
	Message string
	// Events is how many events were in the request.
	Events int

	retryAfter time.Duration
}

func (e *Error) Error() string {
	if e.Status == 0 {
		return fmt.Sprintf("viakite: %d event(s) not sent: %s", e.Events, e.Message)
	}
	return fmt.Sprintf("viakite: %d event(s) not sent: %d %s %s", e.Events, e.Status, e.Code, e.Message)
}

// sleepFunc waits d or until ctx ends; tests replace it.
type sleepFunc func(ctx context.Context, d time.Duration) error

func realSleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// backoff is the wait before try n (1, 2, …): 0.5 s doubling, up to 30 s,
// with jitter, or what a 429 asked for (up to a minute).
func backoff(n int, retryAfter time.Duration) time.Duration {
	if retryAfter > 0 {
		return min(retryAfter, time.Minute)
	}
	base := min(500*time.Millisecond<<min(n-1, 10), 30*time.Second)
	return base/2 + time.Duration(rand.Int63n(int64(base/2)+1))
}

func retryable(status int) bool { return status == http.StatusTooManyRequests || status >= 500 }

// send posts one batch, trying again on network errors, timeouts, 429 and
// 5xx up to MaxRetries times. Every try sets sent, so the server corrects
// the clock from the same moment; every event keeps its id, so a batch
// that reached the server before a timeout is still stored once.
func (c *Client) send(ctx context.Context, events []wireEvent) error {
	var last *Error
	for attempt := 0; attempt <= c.opts.MaxRetries; attempt++ {
		if attempt > 0 {
			if err := c.sleep(ctx, backoff(attempt, last.retryAfter)); err != nil {
				return &Error{Message: err.Error(), Events: len(events)}
			}
		}
		err := c.post(ctx, events)
		if err == nil {
			return nil
		}
		last = err
		if last.Status != 0 && !retryable(last.Status) {
			return last
		}
	}
	return last
}

// post makes one try.
func (c *Client) post(ctx context.Context, events []wireEvent) *Error {
	sent := time.Now().UnixMilli()
	for i := range events {
		events[i].Sent = sent
	}
	body, err := json.Marshal(events)
	if err != nil {
		return &Error{Status: 400, Code: "bad_request", Message: err.Error(), Events: len(events)}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.opts.Endpoint, bytes.NewReader(body))
	if err != nil {
		return &Error{Message: err.Error(), Events: len(events)}
	}
	req.Header.Set("Authorization", "Bearer "+c.opts.SecretKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "viakite-go/"+Version)
	res, err := c.opts.HTTPClient.Do(req)
	if err != nil {
		c.debugf("could not reach Viakite: %v", err)
		return &Error{Message: "could not reach Viakite: " + err.Error(), Events: len(events)}
	}
	defer func() { _ = res.Body.Close() }()
	answer, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	c.debugf("%d %s", res.StatusCode, answer)
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		return nil
	}
	e := &Error{Status: res.StatusCode, Events: len(events)}
	var shape struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(answer, &shape) == nil {
		e.Code, e.Message = shape.Error.Code, shape.Error.Message
	}
	if s, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && s > 0 {
		e.retryAfter = time.Duration(s) * time.Second
	}
	return e
}

func (c *Client) debugf(format string, args ...any) {
	if c.opts.Debug {
		log.Printf("viakite: "+format, args...)
	}
}
