package main

import (
	"fmt"
	"net/http"

	conlogger "github.com/gin-contrib/logger"
	"github.com/gin-gonic/gin"
	"github.com/rs/zerolog"
	apiv1 "gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/api/v1"
	"gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/config"
	"gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/logger"
	"gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/version"
)

var log zerolog.Logger = logger.
	MyLogger.
	With().
	Str("pkg", "main").
	Logger()

func index(c *gin.Context) {
	c.JSON(http.StatusOK, "Welcome to NATS Proxy for TektonEvents")
}

func healthz(c *gin.Context) {
	c.String(http.StatusOK, "OK")
}

func appVersion(c *gin.Context) {
	version := map[string]string{
		"version":  version.VERSION,
		"revision": version.REVISION,
	}

	c.JSON(http.StatusOK, version)
}

func main() {
	// custom_logger := gin.LoggerWithConfig(gin.LoggerConfig{
	// 	Formatter: func(param gin.LogFormatterParams) string {
	// 		return fmt.Sprintf("[%s] %s %s %d %s\n",
	// 			param.TimeStamp.Format(time.RFC3339),
	// 			param.Method,
	// 			param.Path,
	// 			param.StatusCode,
	// 			param.ErrorMessage,
	// 		)
	// 	},
	// 	Output: os.Stdout,
	// })

	r := gin.New()
	r.Use(conlogger.SetLogger(
		conlogger.WithLogger(func(_c *gin.Context, _l zerolog.Logger) zerolog.Logger {
			return log
		}),
		conlogger.WithSkipPath([]string{"/healthz"})))

	r.SetTrustedProxies(nil)

	address := fmt.Sprintf("%s:%d",
		config.Conf.Server.Host,
		config.Conf.Server.Port)

	// TODO: Check NATS Tekton streams and consumers status
	// go tknats.SetupNATS()

	r.GET("/", index)
	r.POST("/", index)
	r.GET("/healthz", healthz)
	r.GET("/version", appVersion)

	v1Group := r.Group("/api/v1")
	{
		v1Group.POST("/event", apiv1.EventsHandler())
	}

	log.
		Info().
		Str("host", config.Conf.Server.Host).
		Int("port", config.Conf.Server.Port).
		Str("version", version.VERSION).
		Str("revision", version.REVISION).
		Msg("Starting server")

	log.
		Fatal().
		Err(http.ListenAndServe(address, r))
}
