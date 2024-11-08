package nats

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	cesqlv2 "github.com/cloudevents/sdk-go/sql/v2"
	cesqlparser "github.com/cloudevents/sdk-go/sql/v2/parser"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/nats-io/nats.go"
	"github.com/rs/zerolog"
	"gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/config"
	"gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/logger"
	"gitlab.casa-systems.com/dimitar.georgievski/nats-events-proxy/pkg/notify"
)

type ceSqlParsed struct {
	name   string
	target string
	exp    cesqlv2.Expression
}

var (
	js              nats.JetStreamContext
	isNatsConnected bool           = false
	log             zerolog.Logger = logger.
			MyLogger.
			With().
			Str("pkg", "events").
			Logger()

	ceSql []ceSqlParsed
)

// Hand over the event to ProcessEvent and return
func ReceiveEvent(event cloudevents.Event) {
	go ProcessEvent(event)
}

// SetupNATS - check the existence and configuration of
// Tekton Streams and Consumers.
// Deprecated
func SetupNATS() {
	setupStreams()
	setupConsumers()
}

// setupStreams - automate the setup, sets Events streams and
// consumers at boot time
//
//	https://github.com/nats-io/nats.go#jetstream-basic-management
//	https://github.com/nats-io/nats.go/blob/main/test/js_test.go
func setupStreams() error {
	log.
		Info().
		Msg("Checking streams status in NATS.")

	for _, strCfg := range config.Conf.Nats.StreamsConfig {
		strInfo, err := js.StreamInfo(strCfg.Name)
		if err == nats.ErrStreamNotFound {
			log.
				Info().
				Str("stream", strCfg.Name).
				Msg("Stream missing. Will create it")

			err := createStream(strCfg)
			if err != nil {
				log.Err(err).Msg("SetupStreams failed")
			}

			continue
		}

		if err != nil {
			log.Err(err).Msg("SetupStreams failed")
			continue
		}

		log.
			Debug().
			Str("stream", strInfo.Config.Name).
			Msg("Stream exists")
	}

	return nil
}

// createStream - create the stream
func createStream(strCfg config.StreamConfig) error {

	strInfo, err := js.AddStream(&nats.StreamConfig{
		Name:              strCfg.Name,
		Description:       strCfg.Description,
		Subjects:          strCfg.Subjects,
		Retention:         RetentionPolicy(strCfg.Retention),
		Discard:           DiscardPolicy(strCfg.Discard),
		MaxConsumers:      strCfg.MaxConsumers,
		MaxMsgs:           strCfg.MaxMsgs,
		MaxBytes:          strCfg.MaxBytes,
		MaxAge:            strCfg.MaxAge,
		MaxMsgsPerSubject: strCfg.MaxMsgsPerSubject,
		MaxMsgSize:        strCfg.MaxMsgSize,
		Storage:           StorageType(strCfg.Storage),
		Replicas:          strCfg.Rplicas,
		NoAck:             strCfg.NoAck,
		Duplicates:        strCfg.Duplicates,
		Placement:         strCfg.Placement,
		DenyDelete:        strCfg.DenyDelete,
		DenyPurge:         strCfg.DenyPurge,
		AllowRollup:       strCfg.AllowRollup,
		AllowDirect:       strCfg.AllowDirect,
	})

	if err != nil {
		log.
			Err(err).
			Msg("createStream failed")
		return err
	}

	log.
		Info().
		Str("stream", strInfo.Config.Name).
		Msg("Stream created successfully")

	return nil
}

// SetupConsumers -
func setupConsumers() error {
	log.
		Info().
		Msg("Checking consumers status in NATS.")

	for _, conCfg := range config.Conf.Nats.ConsumersConfig {
		conInfo, err := js.ConsumerInfo(conCfg.Stream, conCfg.Name)
		if err == nats.ErrConsumerNotFound {
			log.
				Info().
				Str("consumer", conCfg.Name).
				Str("stream", conCfg.Stream).
				Msg("Consumer missing. Will create it")

			err := createConsumer(conCfg)
			if err != nil {
				log.Err(err).Msg("setupConsumers failed")
			}

			continue
		}

		if err != nil {
			log.Err(err).Msg("setupConsumers failed")
			continue
		}

		log.
			Debug().
			Str("consumer", conInfo.Name).
			Str("stream", conInfo.Stream).
			Msg("Consumer exists")

	}

	return nil
}

// createConsumer - Creates a consumer if missing
func createConsumer(cfg config.ConsumerConfig) error {

	strInfo, err := js.AddConsumer(cfg.Stream, &nats.ConsumerConfig{
		Name:            cfg.Name,
		Description:     cfg.Description,
		FilterSubject:   cfg.FilterSubject,
		DeliverSubject:  cfg.DeliverSubject,
		DeliverGroup:    cfg.DeliverGroup,
		DeliverPolicy:   DeliverPolicy(cfg.DeliverPolicy),
		AckPolicy:       AckPolicy(cfg.AckPolicy),
		AckWait:         cfg.AckWait,
		ReplayPolicy:    ReplayPolicy(cfg.ReplayPolicy),
		Heartbeat:       cfg.Heartbeat,
		FlowControl:     cfg.FlowControl,
		MaxDeliver:      cfg.MaxDeliver,
		MaxAckPending:   cfg.MaxAckPending,
		SampleFrequency: cfg.SampleFrequency,
	})

	if err != nil {
		log.
			Err(err).
			Msg("createSConsumer failed")
		return err
	}

	log.
		Info().
		Str("consumer", strInfo.Name).
		Str("stream", strInfo.Stream).
		Msg("Consumer created successfully")

	return nil
}

// Process and push event into NATS strean
func ProcessEvent(event cloudevents.Event) error {
	if config.Conf.Nats.DumpEvents != nil && config.Conf.Nats.DumpEvents.PrintReqFields {
		DumpEvent(event)
		return nil
	}

	if !isNatsConnected {
		err := fmt.Errorf("NATS not connected")
		log.
			Err(err).
			Msg("ProcessEvent")
		return err
	}

	eventType := event.Type()
	log.
		Debug().
		Str("event", eventType).
		Msg("ProcessEvent")

	var subject string
	for _, ce := range ceSql {
		res, err := ce.exp.Evaluate(event)
		if err != nil {
			log.
				Err(err).
				Str("id", event.ID()).
				Str("name", ce.name).
				Str("target", ce.target).
				Msg("eval cel")

			go notify.NotifyFailure("nats", "Process event exp eval error", err.Error())
			continue
		}

		// publish event if it evaluates correctly.
		switch t := res.(type) {
		case bool:
			// process next rule if eval fails
			if !res.(bool) {
				continue
			}

			if ce.target == "CE_TYPE" {
				subject = eventType
			} else {
				subject = ce.target
			}

			encEvent, err := json.Marshal(event)
			if err != nil {
				log.
					Err(err).
					Str("eventType", eventType).
					Msg("ProcessEvent")
				go notify.NotifyFailure("nats", "Process event json marshal error", err.Error())
				return err
			}

			// ack, err := js.Publish(subject, encEvent)
			ack, err := js.PublishAsync(subject, encEvent)
			if err != nil {
				log.
					Err(err).
					Str("eventType", eventType).
					Msg("ProcessEvent async publish")
				go notify.NotifyFailure("nats", "Process event publish error", err.Error())
				return err
			}

			select {
			case ok := <-ack.Ok():
				log.
					Debug().
					Str("id", event.ID()).
					Str("source", event.Source()).
					Str("type", eventType).
					Str("stream", ok.Stream).
					Bool("dup", ok.Duplicate).
					Str("reply", ack.Msg().Reply).
					Msg("event pub")

			case ko := <-ack.Err():
				log.
					Err(ko).
					Str("id", event.ID()).
					Str("source", event.Source()).
					Str("type", eventType).
					Str("reply", ack.Msg().Reply).
					Msg("event pub")
				go notify.NotifyFailure("nats", "Process event ack error", err.Error())
			}

		default:
			log.
				Debug().
				Str("id", event.ID()).
				Str("source", event.Source()).
				Str("type", eventType).
				Str("res", fmt.Sprintf("sql_type: %t | res: %v", t, res)).
				Msg("Unknown rule")
		}
	}

	return nil
}

// Used in testing. Dump the existing event
func DumpEvent(event cloudevents.Event) error {
	eventType := event.Type()
	log.
		Debug().
		Str("event", eventType).
		Msg("ProcessEvent")

	var subject string
	for _, ce := range ceSql {
		res, err := ce.exp.Evaluate(event)
		if err != nil {
			log.
				Err(err).
				Str("name", ce.name).
				Str("target", ce.target).
				Msg("eval cel")
			continue
		}

		switch t := res.(type) {
		case bool:
			// process next rule if eval fails
			if !res.(bool) {
				continue
			}

			if ce.target == "CE_TYPE" {
				subject = eventType
			} else {
				subject = ce.target
			}

			if config.Conf.Nats.DumpEvents != nil &&
				config.Conf.Nats.DumpEvents.PrintReqFields {
				fmtCloudEvent := `
				CloudEvent: 
				  Type: %s 
				  Source: %s
				  Subject: %s
					
				`
				fmt.Printf(fmtCloudEvent,
					eventType,
					event.Source(),
					subject)
			}

		default:
			log.
				Debug().
				Str("res", fmt.Sprintf("type: %t | res: %v", t, res)).
				Msg("Unknown rule")
		}
	}

	return nil
}

func init() {

	var err error

	// parse CE filters to make evaluation fast
	for i, e := range config.Conf.Routing.Filters {
		fmt.Printf(" ceSQL %d - %s", i, e.Name)
		expression, err := cesqlparser.Parse(e.Cel)
		if err != nil {
			log.
				Err(err).
				Str("cel", e.Cel).
				Msg("nats init")
			go notify.NotifyFailure("nats", "NATS(init) routing filters parse error", err.Error())
			continue
		}
		ceSql = append(ceSql, ceSqlParsed{
			name:   e.Name,
			target: e.Target,
			exp:    expression,
		})
	}

	natsAddress := fmt.Sprintf("%s:%d",
		config.Conf.Nats.Url,
		config.Conf.Nats.Port)

	log.
		Info().
		Str("address", natsAddress).
		Msg("Connecting to NATS")

	hostName, ok := os.LookupEnv("HOSTNAME")
	if !ok {
		hostName = config.Conf.Nats.ClientDefaultName
	}

	opts := nats.Options{
		Servers:        []string{natsAddress},
		Name:           hostName,
		AllowReconnect: true,
		MaxReconnect:   10,
		ReconnectWait:  5 * time.Second,
		Timeout:        4 * time.Second,
	}

	nc, err := opts.Connect()
	if err != nil {
		log.
			Err(err).
			Msg("Failed to connect to NATS")

		isNatsConnected = false

		go notify.NotifyFailure("nats", "NATS(init) failed to connect", err.Error())
		return
	}
	// nc, _ := nats.Connect(natsAddress,
	// 	nats.Name(hostName))
	enc, _ := nats.NewEncodedConn(nc, nats.JSON_ENCODER)
	if err != nil {
		isNatsConnected = false
		log.
			Err(err).
			Msg("Failed to created new JSON encoder")
		go notify.NotifyFailure("nats", "NATS(init) failed JSON encoder", err.Error())
		return
	}

	js, err = enc.Conn.JetStream()
	if err != nil {
		isNatsConnected = false
		log.
			Err(err).
			Msg("Failed to connect to stream")
		go notify.NotifyFailure("nats", "NATS(init) failed JetStream", err.Error())
		return
	}

	isNatsConnected = true
}
