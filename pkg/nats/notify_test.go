package nats

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"

	"gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/config"
)

// notifySink is the single endpoint every fire-and-forget notify.NotifyFailure
// POST targets during the test binary, so error paths can be asserted on via
// notifyPosts.
var notifySink = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
	atomic.AddInt32(&notifyPosts, 1)
	w.WriteHeader(http.StatusOK)
}))

// Pin config.Conf.Notify.* as a package-level initializer rather than in an init()
// function: package-level initializers run before ALL init() functions (including
// nats.go's init(), which spawns a fire-and-forget notify.NotifyFailure goroutine at
// nats.go:297 that reads these values). Setting them here makes the write
// happen-before that read, keeping the suite race-free under `go test -race`.
var _ = func() struct{} {
	config.Conf.Notify.ErrURL = notifySink.URL
	config.Conf.Notify.AppName = "test"
	return struct{}{}
}()

// notifyPosts counts POSTs received by notifySink; used to assert that error
// paths surface a failure notification.
var notifyPosts int32
