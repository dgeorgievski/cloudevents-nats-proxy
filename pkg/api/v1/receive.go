package v1

import (
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/gin-gonic/gin"
	"github.com/rs/zerolog/log"
	tknats "gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/nats"
)

func EventsHandler() gin.HandlerFunc {

	return func(c *gin.Context) {
		// CloudEvent handler
		p, err := cloudevents.NewHTTP()
		if err != nil {
			log.Fatal().
				Err(err).
				Msg("Failed to create protocol")
		}

		ceh, err := cloudevents.NewHTTPReceiveHandler(c, p, tknats.ProcessEvent)
		if err != nil {
			log.Fatal().
				Err(err).
				Msg("failed to create handler")
		}

		ceh.ServeHTTP(c.Writer, c.Request)
	}
}
