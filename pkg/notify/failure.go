package notify

// NotifyFailure reports a proxy error to the healthcat-events err ingestion
// endpoint. The signature is unchanged; the HTTP POST has moved off this path.
// NotifyFailure builds a task and hands it to the bounded worker pool, which
// owns all goroutines and bounds the POST with a client timeout + retries. It
// returns immediately and never blocks the event-processing path.
func NotifyFailure(eventType string,
	title string,
	msg string) {
	p.enqueue(task{
		eventType: eventType,
		title:     title,
		msg:       msg,
	})
}
