package notify

import (
	restyv2 "github.com/go-resty/resty/v2"
	"github.com/rs/zerolog"
	"gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/config"
	"gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/logger"
)

var (
	client *restyv2.Client = restyv2.New()
	log    zerolog.Logger  = logger.
		MyLogger.
		With().
		Str("pkg", "notify").
		Logger()
)

// Post critical error to healthcat-events API err ingestion endpoint
func NotifyFailure(eventType string,
	title string,
	msg string) {

	req := client.R().
		SetFormData(map[string]string{
			"eventType": eventType,
			"app":       config.Conf.Notify.AppName,
			"title":     title,
			"msg":       msg,
		})

	resp, err := req.Post(config.Conf.Notify.ErrURL)
	if err != nil {
		log.
			Err(err).
			Str("type", eventType).
			Str("title", title).
			Str("msg", msg).
			Str("status", resp.Status()).
			Msg("NotifyFailure")
		return
	}

	log.
		Debug().
		Str("type", eventType).
		Str("title", title).
		Str("msg", msg).
		Str("status", resp.Status()).
		Msg("NotifyFailure")
}
