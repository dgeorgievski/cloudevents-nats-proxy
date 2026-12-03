package notify

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	restyv2 "github.com/go-resty/resty/v2"
	"github.com/rs/zerolog"

	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/config"
	"github.com/dgeorgievski/cloudevents-nats-proxy/pkg/logger"
)

// Pool/client tuning defaults. Each is applied in applySettings when the
// corresponding config value is <= 0, so a zero-value config stays "unset"
// and every real bound is enforced centrally in notify.Start / the lazy pool.
const (
	defaultTimeout             = 15 * time.Second
	defaultRetryCount          = 3
	defaultRetryMaxTime        = 5 * time.Second // cap retry back-off so a slow/hung sink cannot wedge the pool for minutes
	defaultMaxIdleConns        = 32
	defaultMaxIdleConnsPerHost = 16
	defaultIdleConnTimeout     = 5 * time.Second // reap idle/stuck connections quickly instead of after 30s
	defaultQueueSize           = 256
	defaultPoolSize            = 8
	dropWarnInterval           = time.Minute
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
// concurrency-safe), so no mutex guards it. The closing gate and the WaitGroup
// counter are guarded by dropMu (so enqueue's Add cannot race Drain's Wait);
// the rest stays atomic, keeping the pool race-free.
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
	p.client = restyv2.New()
	p.applySettings()
	// Allocate the task channel here (the var-p initializer omits it, mirroring
	// production): a nil channel would drop every enqueue and wedge the workers.
	p.tasks = make(chan task, p.queue)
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
// when full it drops the task (and rate-limits a warning) so the event path
// never blocks.
func (p *pool) enqueue(t task) {
	p.once.Do(p.init)

	// Hold dropMu across the closing check and wg.Add so it can neither race
	// with Drain's closing.Store(true)+wg.Wait (an Add against a zero counter
	// is a Go 1.27 WaitGroup panic) nor with drop()'s own dropMu use.
	p.dropMu.Lock()
	if p.closing.Load() {
		p.dropMu.Unlock()
		p.drop(t)
		return
	}
	p.wg.Add(1)
	p.dropMu.Unlock()

	// Non-blocking backpressure: enqueue when the buffer has room, otherwise drop
	// immediately. We never wait for a free slot — that would block the event
	// path, and a hung endpoint wedging the workers must never stall event
	// processing. Waiting up to a throttle tick (as a bounded-wait variant does)
	// would make a burst of N enqueues against a saturated pool block for N ticks
	// cumulatively, so we drop instead.
	select {
	case p.tasks <- t:
		return
	default:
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
	// and hand it to the client. Keep-alives are enabled (DisableKeepAlives left
	// unset) so the idle-conn knobs take effect and connections are reused;
	// CloseIdleConnections() in Drain reaps any stuck connections. The client's
	// own timeout is per-attempt (httpClient.Timeout), which bounds each POST;
	// the retry back-off is capped by RetryMaxWaitTime, so the worst-case POST
	// lifetime is finite: (RetryCount+1) x Timeout + RetryCount x RetryMaxWaitTime.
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
	// Set closing under dropMu so it is ordered before wg.Wait below and cannot
	// race with enqueue's closing-check + wg.Add.
	p.dropMu.Lock()
	p.closing.Store(true)
	p.dropMu.Unlock()
	p.closeOnce.Do(func() { close(p.done) })

	me := p
	done := make(chan struct{})
	go func() {
		me.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
	}
	// Every post has now returned (or the ctx expired), so no connection is in
	// flight: close any left idle by a hung sink. resty's per-attempt timeout does
	// not close the underlying socket on a hung endpoint, so without this the
	// client-side read goroutines and the server-side handlers linger until the
	// idle-conn timeout — which would leave goroutines past Drain.
	p.client.GetClient().CloseIdleConnections()
}

// Close stops the workers. It is idempotent and safe to call after Drain (the
// normal path) or on its own: closing done makes workers drain and exit, and
// Close waits for them.
func Close() {
	p.closeOnce.Do(func() {
		// Set closing under dropMu, matching Drain, so enqueue's closing-check +
		// wg.Add stays serialized against any concurrent WaitGroup use.
		p.dropMu.Lock()
		p.closing.Store(true)
		p.dropMu.Unlock()
		close(p.done)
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
