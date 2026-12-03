package viakite

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"
)

// maxBatchBytes keeps a request under the API's 500 KB.
const maxBatchBytes = 450 << 10

// The errors Track and Identify answer. The event is not sent.
var (
	ErrNoName    = errors.New("viakite: Track needs an event name")
	ErrNoUserID  = errors.New("viakite: Identify needs a user id")
	ErrQueueFull = errors.New("viakite: the queue is full; event dropped")
	ErrShutDown  = errors.New("viakite: the client is shut down")
)

// Client sends events from a server. It is safe for use by many goroutines.
// Make one with New and call Shutdown before the program exits, or the
// events still waiting are lost.
type Client struct {
	opts  Options
	sleep sleepFunc

	mu     sync.Mutex
	queue  []wireEvent
	closed bool
	errs   errorQueue // error events, apart (errors_send.go)

	sessions sessionCounter // requests for release health (errors_sessions.go)

	sending sync.Mutex // one batch on the wire at a time
	wake    chan struct{}
	stop    chan struct{}
	done    chan struct{}
}

// New checks the options and starts the background sender.
func New(o Options) (*Client, error) {
	opts, err := o.resolve()
	if err != nil {
		return nil, err
	}
	c := &Client{opts: opts, sleep: realSleep, wake: make(chan struct{}, 1),
		stop: make(chan struct{}), done: make(chan struct{})}
	go c.loop()
	return c, nil
}

// Track queues a custom event.
func (c *Client) Track(e Event) error {
	if strings.TrimSpace(e.Name) == "" {
		return ErrNoName
	}
	id := e.ID
	if id == "" {
		id = newULID(time.Now())
	}
	return c.add(wireEvent{Type: "event", ID: id, Project: c.opts.Project, TS: millis(e.Timestamp),
		Name: e.Name, Props: e.Props, UserID: e.UserID, URL: e.URL, IP: e.IP, UserAgent: e.UserAgent})
}

// Identify queues an identify event: the user id and their traits.
func (c *Client) Identify(i Identify) error {
	if strings.TrimSpace(i.UserID) == "" {
		return ErrNoUserID
	}
	return c.add(wireEvent{Type: "identify", ID: newULID(time.Now()), Project: c.opts.Project,
		TS: millis(i.Timestamp), UserID: i.UserID, Traits: i.Traits, IP: i.IP, UserAgent: i.UserAgent})
}

// Flush sends every event waiting now, and the request counts of the
// minutes that are over (all of them after Shutdown), and returns once they
// are sent or have failed for good. It returns the failures, joined; the
// events of a failed batch are not tried again.
func (c *Client) Flush(ctx context.Context) error {
	c.sending.Lock()
	defer c.sending.Unlock()
	var errs []error
	for {
		batch := c.next()
		if len(batch) == 0 {
			c.mu.Lock()
			closed := c.closed
			c.mu.Unlock()
			errs = append(errs, c.flushErrors(ctx), c.flushSessions(ctx, closed))
			return errors.Join(errs...)
		}
		if err := c.send(ctx, batch); err != nil {
			errs = append(errs, err)
		}
	}
}

// Shutdown stops the background sender and sends what waits. After it,
// Track and Identify answer ErrShutDown. ctx bounds how long it may take.
func (c *Client) Shutdown(ctx context.Context) error {
	c.mu.Lock()
	already := c.closed
	c.closed = true
	c.mu.Unlock()
	if !already {
		close(c.stop)
		<-c.done
	}
	return c.Flush(ctx)
}

func (c *Client) add(e wireEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.closed:
		return ErrShutDown
	case len(c.queue) >= c.opts.MaxQueueSize:
		return ErrQueueFull
	}
	c.queue = append(c.queue, e)
	if len(c.queue) >= c.opts.FlushAt {
		select {
		case c.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

// next takes the next batch off the queue: up to 100 events and 450 KB.
func (c *Client) next() []wireEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	size, n := 2, 0
	for n < len(c.queue) && n < MaxBatch {
		b, _ := json.Marshal(c.queue[n])
		size += len(b) + 1
		if n > 0 && size > maxBatchBytes {
			break
		}
		n++
	}
	batch := append([]wireEvent(nil), c.queue[:n]...)
	c.queue = c.queue[n:]
	return batch
}

// loop sends in the background: when FlushAt events wait and every
// FlushInterval, until Shutdown. Failures go to OnError.
func (c *Client) loop() {
	defer close(c.done)
	var tick <-chan time.Time
	if c.opts.FlushInterval > 0 {
		t := time.NewTicker(c.opts.FlushInterval)
		defer t.Stop()
		tick = t.C
	}
	for {
		select {
		case <-c.stop:
			return
		case <-c.wake:
		case <-tick:
		}
		if err := c.Flush(context.Background()); err != nil {
			c.opts.OnError(err)
		}
	}
}
