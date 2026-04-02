package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type config struct {
	amqpURL        string
	timeout        time.Duration
	opTimeout      time.Duration
	heartbeat      time.Duration
	queue          string
	createQueue    bool
	exchange       string
	exchangeType   string
	createExchange bool
	bindQueue      bool
	routingKey     string
	payload        string
	keepArtifacts  bool
	jsonOutput     bool
	enableConfirms bool
}

type stepResult struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	DurationMS int64  `json:"duration_ms"`
	Detail     string `json:"detail,omitempty"`
	Error      string `json:"error,omitempty"`
	Critical   bool   `json:"critical"`
}

type probeReport struct {
	Target     string       `json:"target"`
	StartedAt  time.Time    `json:"started_at"`
	FinishedAt time.Time    `json:"finished_at"`
	DurationMS int64        `json:"duration_ms"`
	Passed     bool         `json:"passed"`
	Steps      []stepResult `json:"steps"`

	failedCritical bool
}

func (r *probeReport) addStep(name string, started time.Time, err error, detail string, critical bool) {
	status := "ok"
	errText := ""
	if err != nil {
		status = "fail"
		errText = err.Error()
		if critical {
			r.failedCritical = true
		}
	}

	r.Steps = append(r.Steps, stepResult{
		Name:       name,
		Status:     status,
		DurationMS: time.Since(started).Milliseconds(),
		Detail:     detail,
		Error:      errText,
		Critical:   critical,
	})
}

func main() {
	cfg := parseFlags()

	report := runProbe(cfg)
	if cfg.jsonOutput {
		out, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "marshal json failed: %v\n", err)
			os.Exit(2)
		}
		fmt.Println(string(out))
	} else {
		printReport(report)
	}

	if !report.Passed {
		os.Exit(2)
	}
}

func parseFlags() config {
	cfg := config{}

	flag.StringVar(&cfg.amqpURL, "url", "amqp://guest:guest@localhost:5672/", "RabbitMQ AMQP URL")
	flag.DurationVar(&cfg.timeout, "timeout", 15*time.Second, "overall probe timeout")
	flag.DurationVar(&cfg.opTimeout, "op-timeout", 5*time.Second, "single operation timeout (publish/confirm/consume)")
	flag.DurationVar(&cfg.heartbeat, "heartbeat", 10*time.Second, "AMQP heartbeat interval")

	flag.StringVar(&cfg.queue, "queue", "", "queue name (empty means auto temporary queue)")
	flag.BoolVar(&cfg.createQueue, "create-queue", false, "actively create the queue when -queue is set; otherwise passive check")

	flag.StringVar(&cfg.exchange, "exchange", "", "exchange name (empty means default exchange)")
	flag.StringVar(&cfg.exchangeType, "exchange-type", "direct", "exchange type for declare/passive-check")
	flag.BoolVar(&cfg.createExchange, "create-exchange", false, "actively create the exchange when -exchange is set; otherwise passive check")

	flag.BoolVar(&cfg.bindQueue, "bind-queue", true, "bind queue to exchange when -exchange is set")
	flag.StringVar(&cfg.routingKey, "routing-key", "", "routing key (empty means queue name)")
	flag.StringVar(&cfg.payload, "payload", "", "custom payload (empty means auto-generated)")
	flag.BoolVar(&cfg.keepArtifacts, "keep-artifacts", false, "do not delete auto-created temporary queue")
	flag.BoolVar(&cfg.jsonOutput, "json", false, "print JSON report")
	flag.BoolVar(&cfg.enableConfirms, "confirm", true, "enable publish confirms")

	flag.Parse()

	if cfg.timeout <= 0 {
		cfg.timeout = 15 * time.Second
	}
	if cfg.opTimeout <= 0 {
		cfg.opTimeout = 5 * time.Second
	}
	if cfg.heartbeat <= 0 {
		cfg.heartbeat = 10 * time.Second
	}

	return cfg
}

func runProbe(cfg config) probeReport {
	report := probeReport{
		Target:    maskURL(cfg.amqpURL),
		StartedAt: time.Now(),
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.timeout)
	defer cancel()

	connectStart := time.Now()
	conn, err := amqp.DialConfig(cfg.amqpURL, amqp.Config{
		Heartbeat: cfg.heartbeat,
		Locale:    "en_US",
	})
	report.addStep("Connect AMQP", connectStart, err, fmt.Sprintf("target=%s", maskURL(cfg.amqpURL)), true)
	if err != nil {
		return finishReport(report)
	}
	defer conn.Close()

	channelStart := time.Now()
	ch, err := conn.Channel()
	report.addStep("Open Channel", channelStart, err, "", true)
	if err != nil {
		return finishReport(report)
	}
	defer ch.Close()

	queueName, tempQueue, queueErr := prepareQueue(ch, cfg, &report)
	if queueErr != nil {
		return finishReport(report)
	}

	routingKey := cfg.routingKey
	if routingKey == "" {
		routingKey = queueName
	}

	exchangeErr := prepareExchangeAndBinding(ch, cfg, queueName, routingKey, &report)
	if exchangeErr != nil {
		return finishReport(report)
	}

	consumerTag := "probe-consumer-" + randHex(4)
	consumeStart := time.Now()
	deliveries, err := ch.Consume(queueName, consumerTag, true, false, false, false, nil)
	report.addStep("Create Consumer", consumeStart, err, fmt.Sprintf("queue=%s consumer=%s", queueName, consumerTag), true)
	if err != nil {
		return finishReport(report)
	}

	returns := ch.NotifyReturn(make(chan amqp.Return, 1))

	var confirms <-chan amqp.Confirmation
	if cfg.enableConfirms {
		confirmModeStart := time.Now()
		err = ch.Confirm(false)
		report.addStep("Enable Confirm Mode", confirmModeStart, err, "", false)
		if err == nil {
			confirms = ch.NotifyPublish(make(chan amqp.Confirmation, 1))
		}
	}

	probeID := "probe-" + randHex(8)
	payload := cfg.payload
	if payload == "" {
		payload = fmt.Sprintf("amqp-probe message id=%s sent_at=%s", probeID, time.Now().Format(time.RFC3339Nano))
	}

	publishStart := time.Now()
	err = ch.PublishWithContext(
		ctx,
		cfg.exchange,
		routingKey,
		true,
		false,
		amqp.Publishing{
			ContentType:   "text/plain",
			DeliveryMode:  amqp.Transient,
			Timestamp:     time.Now(),
			MessageId:     probeID,
			CorrelationId: probeID,
			Type:          "amqp-probe",
			Body:          []byte(payload),
		},
	)
	report.addStep(
		"Publish Message",
		publishStart,
		err,
		fmt.Sprintf("exchange=%q routing_key=%q size=%d message_id=%s", cfg.exchange, routingKey, len(payload), probeID),
		true,
	)
	if err != nil {
		return finishReport(report)
	}

	if confirms != nil {
		confirmWaitStart := time.Now()
		var confirmErr error
		var detail string
		select {
		case c := <-confirms:
			detail = fmt.Sprintf("delivery_tag=%d ack=%v", c.DeliveryTag, c.Ack)
			if !c.Ack {
				confirmErr = fmt.Errorf("publisher confirm nack")
			}
		case <-time.After(cfg.opTimeout):
			confirmErr = fmt.Errorf("wait publisher confirm timeout after %s", cfg.opTimeout)
		case <-ctx.Done():
			confirmErr = fmt.Errorf("context done while waiting confirm: %w", ctx.Err())
		}
		report.addStep("Wait Publisher Confirm", confirmWaitStart, confirmErr, detail, true)
		if confirmErr != nil {
			return finishReport(report)
		}
	}

	receiveStart := time.Now()
	var got amqp.Delivery
	var receiveErr error
	receiveDetail := ""
	select {
	case ret, ok := <-returns:
		if !ok {
			receiveErr = fmt.Errorf("broker return channel closed unexpectedly")
			break
		}
		receiveErr = fmt.Errorf(
			"message returned by broker reply_code=%d reply_text=%q exchange=%q routing_key=%q",
			ret.ReplyCode,
			ret.ReplyText,
			ret.Exchange,
			ret.RoutingKey,
		)
	case d, ok := <-deliveries:
		if !ok {
			receiveErr = fmt.Errorf("consumer delivery channel closed unexpectedly")
			break
		}
		got = d
		receiveDetail = fmt.Sprintf(
			"message_id=%s correlation_id=%s size=%d redelivered=%v",
			d.MessageId,
			d.CorrelationId,
			len(d.Body),
			d.Redelivered,
		)
	case <-time.After(cfg.opTimeout):
		receiveErr = fmt.Errorf("wait consume timeout after %s", cfg.opTimeout)
	case <-ctx.Done():
		receiveErr = fmt.Errorf("context done while consuming: %w", ctx.Err())
	}
	report.addStep("Receive Message", receiveStart, receiveErr, receiveDetail, true)
	if receiveErr != nil {
		return finishReport(report)
	}

	verifyStart := time.Now()
	var verifyErr error
	if got.CorrelationId != probeID {
		verifyErr = fmt.Errorf("correlation_id mismatch expect=%s got=%s", probeID, got.CorrelationId)
	} else if got.MessageId != probeID {
		verifyErr = fmt.Errorf("message_id mismatch expect=%s got=%s", probeID, got.MessageId)
	} else if string(got.Body) != payload {
		verifyErr = fmt.Errorf("body mismatch expect=%q got=%q", payload, string(got.Body))
	}
	report.addStep("Verify Message", verifyStart, verifyErr, "compare message_id/correlation_id/body", true)

	if tempQueue && !cfg.keepArtifacts {
		cleanupStart := time.Now()
		_, err = ch.QueueDelete(queueName, false, false, false)
		report.addStep("Cleanup Temp Queue", cleanupStart, err, "queue="+queueName, false)
	}

	return finishReport(report)
}

func prepareQueue(ch *amqp.Channel, cfg config, report *probeReport) (string, bool, error) {
	if cfg.queue == "" {
		name := "amqp-probe-" + randHex(6)
		start := time.Now()
		q, err := ch.QueueDeclare(name, false, true, true, false, nil)
		report.addStep("Declare Temp Queue", start, err, fmt.Sprintf("queue=%s durable=false auto_delete=true exclusive=true", name), true)
		if err != nil {
			return "", false, err
		}
		return q.Name, true, nil
	}

	if cfg.createQueue {
		start := time.Now()
		q, err := ch.QueueDeclare(cfg.queue, false, false, false, false, nil)
		report.addStep("Declare Queue", start, err, "queue="+cfg.queue, true)
		if err != nil {
			return "", false, err
		}
		return q.Name, false, nil
	}

	start := time.Now()
	q, err := ch.QueueDeclarePassive(cfg.queue, false, false, false, false, nil)
	report.addStep("Check Queue(Passive)", start, err, "queue="+cfg.queue, true)
	if err != nil {
		return "", false, err
	}
	return q.Name, false, nil
}

func prepareExchangeAndBinding(ch *amqp.Channel, cfg config, queueName, routingKey string, report *probeReport) error {
	if cfg.exchange == "" {
		start := time.Now()
		report.addStep("Use Default Exchange", start, nil, fmt.Sprintf("routing_key=%q", routingKey), true)
		return nil
	}

	if cfg.createExchange {
		start := time.Now()
		err := ch.ExchangeDeclare(cfg.exchange, cfg.exchangeType, false, false, false, false, nil)
		report.addStep("Declare Exchange", start, err, fmt.Sprintf("exchange=%q type=%q", cfg.exchange, cfg.exchangeType), true)
		if err != nil {
			return err
		}
	} else {
		start := time.Now()
		err := ch.ExchangeDeclarePassive(cfg.exchange, cfg.exchangeType, false, false, false, false, nil)
		report.addStep("Check Exchange(Passive)", start, err, fmt.Sprintf("exchange=%q type=%q", cfg.exchange, cfg.exchangeType), true)
		if err != nil {
			return err
		}
	}

	if cfg.bindQueue {
		start := time.Now()
		err := ch.QueueBind(queueName, routingKey, cfg.exchange, false, nil)
		report.addStep("Bind Queue", start, err, fmt.Sprintf("queue=%q exchange=%q routing_key=%q", queueName, cfg.exchange, routingKey), true)
		if err != nil {
			return err
		}
	}
	return nil
}

func finishReport(report probeReport) probeReport {
	report.FinishedAt = time.Now()
	report.DurationMS = report.FinishedAt.Sub(report.StartedAt).Milliseconds()
	report.Passed = !report.failedCritical
	return report
}

func printReport(report probeReport) {
	finalResult := "PASS"
	if !report.Passed {
		finalResult = "FAIL"
	}

	fmt.Println("AMQP Probe Report")
	fmt.Printf("Target       : %s\n", report.Target)
	fmt.Printf("Started At   : %s\n", report.StartedAt.Format(time.RFC3339))
	fmt.Printf("Finished At  : %s\n", report.FinishedAt.Format(time.RFC3339))
	fmt.Printf("Duration     : %dms\n", report.DurationMS)
	fmt.Printf("Final Result : %s\n", finalResult)
	fmt.Println(strings.Repeat("-", 72))

	for i, step := range report.Steps {
		fmt.Printf("%2d. [%s] %s (%dms)\n", i+1, strings.ToUpper(step.Status), step.Name, step.DurationMS)
		if step.Detail != "" {
			fmt.Printf("    detail: %s\n", step.Detail)
		}
		if step.Error != "" {
			fmt.Printf("    error : %s\n", step.Error)
		}
	}
}

func maskURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	if u.User != nil {
		user := u.User.Username()
		if _, has := u.User.Password(); has {
			u.User = url.UserPassword(user, "******")
		}
	}
	return strings.ReplaceAll(u.String(), "%2A", "*")
}

func randHex(byteLen int) string {
	if byteLen <= 0 {
		byteLen = 4
	}
	b := make([]byte, byteLen)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}
