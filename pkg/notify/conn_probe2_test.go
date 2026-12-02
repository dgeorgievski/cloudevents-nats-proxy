package notify

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	restyv2 "github.com/go-resty/resty/v2"
)

func runProbe9(rht time.Duration) {
	var exits int64
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		atomic.AddInt64(&exits, 1)
	}))
	defer sink.Close()

	tr := &http.Transport{
		MaxIdleConns:        32,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     30 * time.Second,
		DisableKeepAlives:   true,
		ResponseHeaderTimeout: rht,
	}
	client := restyv2.New().SetTransport(tr).
		SetTimeout(30 * time.Millisecond).SetRetryCount(1).SetRetryMaxWaitTime(10 * time.Millisecond)

	const workers = 4
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, _ = client.R().SetFormData(map[string]string{"a": "b"}).Post(sink.URL)
			}
		}()
	}

	base := runtime.NumGoroutine()
	time.Sleep(500 * time.Millisecond)
	fmt.Printf("rht=%dms: burst excess=%d exits=%d\n", rht.Milliseconds(), runtime.NumGoroutine()-base, atomic.LoadInt64(&exits))

	close(stop)
	wg.Wait()
	time.Sleep(400 * time.Millisecond)
	fmt.Printf("rht=%dms: after stop+400ms excess=%d exits=%d\n", rht.Milliseconds(), runtime.NumGoroutine()-base, atomic.LoadInt64(&exits))
}

func TestConnRespHeaderTimeout(t *testing.T) {
	runProbe9(0)
	runProbe9(200 * time.Millisecond)
}
