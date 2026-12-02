package main

import (
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	restyv2 "github.com/go-resty/resty/v2"
)

var accepted, exits, readErr int64

func main() {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		atomic.AddInt64(&exits, 1)
	})
	go http.Serve(track{Ln: ln}, mux)
	url := "http://" + ln.Addr().String()

	c := restyv2.New().SetTimeout(30 * time.Millisecond).SetRetryCount(0)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				resp, err := c.R().SetFormData(map[string]string{"a": "b"}).Post(url)
				fmt.Printf("err=%v status=%s\n", err, resp.Status())
			}
		}()
	}
	wg.Wait()
	time.Sleep(600 * time.Millisecond)
	fmt.Printf("FINAL: accepted=%d exits=%d serverReadErr=%d\n",
		atomic.LoadInt64(&accepted), atomic.LoadInt64(&exits), atomic.LoadInt64(&readErr))
}

type track struct {
	Ln net.Listener
}

func (l track) Accept() (net.Conn, error) {
	conn, err := l.Ln.Accept()
	if err != nil {
		return nil, err
	}
	atomic.AddInt64(&accepted, 1)
	go func() {
		buf := make([]byte, 32)
		for {
			_, err := conn.Read(buf)
			if err != nil {
				atomic.AddInt64(&readErr, 1)
				return
			}
		}
	}()
	return conn, nil
}
func (l track) Close() error     { return l.Ln.Close() }
func (l track) Addr() net.Addr   { return l.Ln.Addr() }

var _ sync.Mutex
