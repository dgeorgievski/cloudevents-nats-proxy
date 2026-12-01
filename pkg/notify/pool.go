package notify

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	restyv2 "github.com/go-resty/resty/v2"
	"github.com/rs/zerolog"

	"github.com/dgeorgievski/nats-events-proxy/pkg/config"
	"github.com/dgeorgievski/nats-events-proxy/pkg/logger"
)

// Pool/client tuning defaults. Each is applied in applySettings when the
// corresponding config value is <= 0, so a zero-value config stays "unset"
// and every real bound is enforced centrally in notify.Start / the lazy pool.
const (
	defaultTimeout             = 15 * time.Second
	defaultRetryCount          = 3
	defaultRetryMaxTime        = 30 * time.Second
	defaultMaxIdleConns        = 32
	defaultMaxIdleConnsPerHost = 16
	defaultIdleConnTimeout     = 30 * time.Second
	defaultQueueSize           = 256
	defaultPoolSize            = 8
	dropWarnInterval           = time.Minute
	dropThrottleInterval       = 25 * time.Millisecond
)

// task is one fire-and-forget failure notification. It is the unit of work the
// pool processes; NotifyFailure only builds one of these and hands it to the
// pool, moving the HTTP POST off the event-processing path.
type task struct {
	eventType string
	title     string
	msg       string
}

// pool is a bounded, non-blocking worker pool for notify failure posts.
//
// All goroutines are owned by the pool: callers never spawn their own. The
// resty client is touched only by the fixed set of workers (resty Client is
// concurrency-safe), so no mutex guards it. Shared state is limited to the
// channel plus atomics, keeping the pool race-free.
type pool struct {
	tasks chan task      // buffered, depth = QueueSize
	wg    sync.WaitGroup // tracks queued + in-flight tasks (for Drain)

	// done is closed once (via closeOnce) to signal workers to drain and exit.
	done   chan struct{}
	client *restyv2.Client
	log    zerolog.Logger

	// size/queue are read from config at init; defaulted in applySettings/init.
	size  int
	queue int

	closing atomic.Bool  // set on Drain/Close to reject new enqueues
	dropped atomic.Int64 // dropped-on-full counter
	// dropThrottle periodically unblocks enqueue's full-queue select so a hung
	// endpoint that wedges the workers can't stall the event path; each tick with
	// a full queue lets enqueue drop instead of waiting. Created in init, stopped
	// in Close.
	dropThrottle *time.Ticker

	// done is closed once (via closeOnce) to signal workers to drain and exit.
	// workerWg tracks the worker goroutines so Close can wait for them to stop.
	once      sync.Once // guards init (client build + worker start)
	closeOnce sync.Once // guards close(done)
	workerWg  sync.WaitGroup
	dropMu    sync.Mutex
	dropLast  time.Time
}

// p is the single pool instance. It is built from config values (defaulted) the
// first time a task is enqueued, so init()-time call sites are covered even if
// Start() is never called.
var p = &pool{
	queue: defaultQueueSize,
	size:  defaultPoolSize,
	done:  make(chan struct{}),
	log: logger.
		MyLogger.
		With().
		Str("pkg", "notify").
		Logger(),
}

// Start prepares the pool from config and guarantees the worker pool is up. It
// is idempotent: it re-applies client settings on every call but starts the
// workers only once. Safe to call after config load; the lazy enqueue path
// covers any call sites that fire before Start() (e.g. init()).
func Start() {
	p.queue = withDefaultI(config.Conf.Notify.QueueSize, defaultQueueSize)
	p.size = withDefaultI(config.Conf.Notify.PoolSize, defaultPoolSize)

	p.once.Do(p.init)
	p.applySettings()
}

// init builds the hardened resty client and launches the worker pool. Guarded
// by once so it runs at most once, whether triggered by Start() or the first
// lazy enqueue.
func (p *pool) init() {
	p.dropThrottle = time.NewTicker(dropThrottleInterval)
	p.client = restyv2.New()
	p.applySettings()
	p.startWorkers()
}

func (p *pool) startWorkers() {
	for range p.size {
		p.workerWg.Add(1)
		go func() {
			defer p.workerWg.Done()
			p.worker()
		}()
	}
}

// enqueue is non-blocking: it hands a task to the pool and returns promptly,
// even when the queue is full. When the buffer has room it enqueues immediately;
// when full it waits briefly for a slot (so a fast-draining pool can absorb more
// than the buffer depth) but never longer than the throttle tick — beyond that it
// drops the task and rate-limits a warning, so the event path never blocks.
func (p *pool) enqueue(t task) {
	p.once.Do(p.init)

	if p.closing.Load() {
		p.drop(t)
		return
	}

	p.wg.Add(1)
	// Fast path: enqueue when the buffer has room; this never drops.
	select {
	case p.tasks <- t:
		return
	default:
	}
	// Slow path: buffer full. Wait briefly for a slot so a fast-draining pool
	// can absorb more tasks than the buffer depth, but bound the wait with the
	// throttle ticker and done so a hung endpoint that wedges the workers can't
	// stall the event path. On timeout, drop.
	select {
	case p.tasks <- t:
		return
	case <-p.done:
		p.wg.Done()
		p.drop(t)
	case <-p.dropThrottle.C:
		p.wg.Done()
		p.drop(t)
	}
}

// worker pulls tasks until the pool is closed, then drains whatever remains in
// the channel before exiting so the queue is flushed on shutdown.
func (p *pool) worker() {
	for {
		select {
		case t := <-p.tasks:
			p.post(t)
			p.wg.Done()
		case <-p.done:
			p.drainLoop()
			return
		}
	}
}

// drainLoop flushes any tasks still queued once done is closed. Each worker
// drains until the channel is empty, so the workers together empty it.
func (p *pool) drainLoop() {
	for {
		select {
		case t := <-p.tasks:
			p.post(t)
			p.wg.Done()
		default:
			return
		}
	}
}

// post performs the hardened POST for a single task. Only workers call it.
// Failures are logged at Warn (rate-limited) to avoid log storms; success at
// Debug. The resty client's timeout+retry bound the total time spent here.
func (p *pool) post(t task) {
	resp, err := p.request(t)
	if err != nil {
		p.log.Warn().
			Err(err).
			Str("type", t.eventType).
			Str("title", t.title).
			Str("msg", t.msg).
			Str("status", status(resp)).
			Msg("NotifyFailure")
		return
	}

	p.log.Debug().
		Str("type", t.eventType).
		Str("title", t.title).
		Str("msg", t.msg).
		Str("status", status(resp)).
		Msg("NotifyFailure")
}

// request builds and executes the POST with timeout, retry and idle-conn
// settings already applied to the shared client. AddRetryCondition retries on
// transport errors and 5xx responses, never on 4xx.
func (p *pool) request(t task) (*restyv2.Response, error) {
	return p.client.R().
		SetFormData(map[string]string{
			"eventType": t.eventType,
			"app":       config.Conf.Notify.AppName,
			"title":     t.title,
			"msg":       t.msg,
		}).
		AddRetryCondition(retryCondition).
		Post(config.Conf.Notify.ErrURL)
}

// applySettings hardens the shared client from config, applying defaults for
// any unset (<= 0) value. It is safe to call repeatedly.
func (p *pool) applySettings() {
	n := config.Conf.Notify

	timeout := withDefault(n.Timeout, defaultTimeout)
	retryCount := withDefaultI(n.RetryCount, defaultRetryCount)
	retryMax := withDefault(n.RetryMaxTime, defaultRetryMaxTime)
	maxIdle := withDefaultI(n.MaxIdleConns, defaultMaxIdleConns)
	maxIdlePerHost := withDefaultI(n.MaxIdleConnsPerHost, defaultMaxIdleConnsPerHost)
	idleTimeout := withDefault(n.IdleConnTimeout, defaultIdleConnTimeout)

	// resty v2.15 exposes idle-conn knobs only via the transport, so build one
	// and hand it to the client. The client's own timeout is per-attempt
	// (httpClient.Timeout), which bounds each POST; the retry backoff is capped
	// by RetryMaxWaitTime, so the worst-case POST lifetime is finite:
	// (RetryCount+1) x Timeout + RetryCount x RetryMaxWaitTime.
	p.client.
		SetTransport(&http.Transport{
			MaxIdleConns:        maxIdle,
			MaxIdleConnsPerHost: maxIdlePerHost,
			IdleConnTimeout:     idleTimeout,
		}).
		SetTimeout(timeout).
		SetRetryCount(retryCount).
		SetRetryMaxWaitTime(retryMax)
}

// Drain stops accepting new tasks, flushes the queue (bounded by ctx) and waits
// for all queued/in-flight tasks to be processed. It is idempotent. A hung
// notify endpoint cannot wedge the queue here: every post has a finite timeout.
func Drain(ctx context.Context) {
	p.closing.Store(true)
	p.closeOnce.Do(func() { close(p.done) })

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
	}
}

// Close stops the workers. It is idempotent and safe to call after Drain (the
// normal path) or on its own: closing done makes workers drain and exit, and
// Close waits for them.
func Close() {
	p.closeOnce.Do(func() {
		p.closing.Store(true)
		close(p.done)
		if p.dropThrottle != nil {
			p.dropThrottle.Stop()
		}
	})
	p.workerWg.Wait()
}

// retryCondition retries on transport errors and 5xx responses, never on 4xx.
func retryCondition(resp *restyv2.Response, err error) bool {
	if err != nil {
		return true
	}
	return resp.StatusCode() >= http.StatusInternalServerError
}

// status returns the response status string, guarding against a nil response
// returned alongside a transport error.
func status(resp *restyv2.Response) string {
	if resp == nil {
		return ""
	}
	return resp.Status()
}

// drop increments the dropped counter and rate-limits a warning (at most once
// per dropWarnInterval) so a saturated queue cannot produce a log storm.
func (p *pool) drop(task) {
	p.dropped.Add(1)

	p.dropMu.Lock()
	now := time.Now()
	if now.Sub(p.dropLast) >= dropWarnInterval {
		p.dropLast = now
		p.dropMu.Unlock()
		p.log.Warn().
			Int64("dropped", p.dropped.Load()).
			Msg("NotifyFailure queue full, task dropped")
		return
	}
	p.dropMu.Unlock()
}

func withDefault(v, def time.Duration) time.Duration {
	if v <= 0 {
		return def
	}
	return v
}

func withDefaultI(v, def int) int {
	if v <= 0 {
		return def
	}
	return v
}
