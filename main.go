package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"net/http"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api/write"
)

// Telemetry is the expected payload format.
// Adjust fields/tags to match your sensors.
type Telemetry struct {
	SensorID    string    `json:"sensor_id"`
	Temperature float64   `json:"temperature"`
	Humidity    float64   `json:"humidity"`
	TS          time.Time `json:"ts"` // optional; if missing we'll use now
}

// If ts arrives as string, we need custom decode.
func (t *Telemetry) UnmarshalJSON(b []byte) error {
	type aux struct {
		SensorID    string  `json:"sensor_id"`
		Temperature float64 `json:"temperature"`
		Humidity    float64 `json:"humidity"`
		TS          *string `json:"ts"`
	}
	var a aux
	if err := json.Unmarshal(b, &a); err != nil {
		return err
	}
	t.SensorID = a.SensorID
	t.Temperature = a.Temperature
	t.Humidity = a.Humidity

	if a.TS == nil || strings.TrimSpace(*a.TS) == "" {
		t.TS = time.Now().UTC()
		return nil
	}
	parsed, err := time.Parse(time.RFC3339, *a.TS)
	if err != nil {
		return fmt.Errorf("invalid ts (want RFC3339): %w", err)
	}
	t.TS = parsed.UTC()
	return nil
}

type Config struct {
	// MQTT
	MQTTBroker   string
	MQTTClientID string
	MQTTUser     string
	MQTTPass     string
	MQTTTopic    string
	MQTTQoS      byte

	// InfluxDB 2.x
	InfluxURL    string
	InfluxToken  string
	InfluxUser   string
	InfluxPass   string
	InfluxOrg    string
	InfluxBucket string
	InfluxMeas   string

	// Allowed sensors (exact IDs)
	SensorIDs map[string]bool
}

func mustEnv(key string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		log.Fatalf("missing env var %s", key)
	}
	return v
}

func envOr(key, def string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	return v
}

func loadConfig() Config {
	// comma-separated list, e.g. "s1,s2,s3"
	sensorList := envOr("SENSOR_IDS", "s1,s2,s3")
	sids := map[string]bool{}
	for _, s := range strings.Split(sensorList, ",") {
		s = strings.TrimSpace(s)
		if s != "" {
			sids[s] = true
		}
	}
	if len(sids) != 3 {
		log.Printf("warning: SENSOR_IDS has %d entries; you said 3 sensors. continuing anyway.", len(sids))
	}

	qosStr := envOr("MQTT_QOS", "1")
	var qos byte = 1
	if qosStr == "0" {
		qos = 0
	} else if qosStr == "2" {
		qos = 2
	}

	return Config{
		MQTTBroker:   mustEnv("MQTT_BROKER"), // e.g. tcp://localhost:1883
		MQTTClientID: envOr("MQTT_CLIENT_ID", "mqtt-influx-bridge"),
		MQTTUser:     envOr("MQTT_USER", ""),
		MQTTPass:     envOr("MQTT_PASS", ""),
		MQTTTopic:    envOr("MQTT_TOPIC", "sensors/+/telemetry"),
		MQTTQoS:      qos,

		InfluxURL:    mustEnv("INFLUX_URL"), // e.g. http://localhost:8086
		InfluxToken:  envOr("INFLUX_TOKEN", ""),
		InfluxUser:   envOr("INFLUX_USER", ""),
		InfluxPass:   envOr("INFLUX_PASS", ""),
		InfluxOrg:    mustEnv("INFLUX_ORG"),
		InfluxBucket: mustEnv("INFLUX_BUCKET"),
		InfluxMeas:   envOr("INFLUX_MEASUREMENT", "sensor_env"),

		SensorIDs: sids,
	}
}

func parseSensorIDFromTopic(topic string) (string, error) {
	// For topic pattern sensors/<id>/telemetry
	parts := strings.Split(topic, "/")
	if len(parts) < 3 {
		return "", errors.New("unexpected topic format")
	}
	if parts[0] != "sensors" {
		return "", errors.New("unexpected topic prefix")
	}
	return parts[1], nil
}

// authTransport injects an Authorization header for basic auth.
type authTransport struct {
	rt     http.RoundTripper
	header string
}

func (a *authTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r2 := r.Clone(r.Context())
	r2.Header.Set("Authorization", "Basic "+a.header)
	return a.rt.RoundTrip(r2)
}

// writeBlocking is a minimal interface for the blocking write API we use.
type writeBlocking interface {
	WritePoint(ctx context.Context, points ...*write.Point) error
}

func main() {
	cfg := loadConfig()

	// Influx client
	var influx influxdb2.Client
	if cfg.InfluxUser != "" {
		// Use basic auth via custom HTTP client (Authorization: Basic ...)
		auth := cfg.InfluxUser + ":" + cfg.InfluxPass
		b := base64.StdEncoding.EncodeToString([]byte(auth))
		tr := http.DefaultTransport
		httpClient := &http.Client{Transport: &authTransport{rt: tr, header: b}}
		opts := influxdb2.DefaultOptions().SetHTTPClient(httpClient)
		influx = influxdb2.NewClientWithOptions(cfg.InfluxURL, "", opts)
	} else {
		influx = influxdb2.NewClient(cfg.InfluxURL, cfg.InfluxToken)
	}
	defer influx.Close()

	writeAPI := influx.WriteAPIBlocking(cfg.InfluxOrg, cfg.InfluxBucket)

	// MQTT client options
	opts := mqtt.NewClientOptions().
		AddBroker(cfg.MQTTBroker).
		SetClientID(cfg.MQTTClientID).
		SetCleanSession(false).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(2 * time.Second).
		SetKeepAlive(30 * time.Second).
		SetPingTimeout(10 * time.Second)

	if cfg.MQTTUser != "" {
		opts.SetUsername(cfg.MQTTUser)
		opts.SetPassword(cfg.MQTTPass)
	}

	// Called when connection is (re)established
	opts.OnConnect = func(c mqtt.Client) {
		log.Printf("connected to MQTT %s", cfg.MQTTBroker)
		if token := c.Subscribe(cfg.MQTTTopic, cfg.MQTTQoS, func(_ mqtt.Client, msg mqtt.Message) {
			handleMessage(cfg, writeAPI, msg)
		}); token.Wait() && token.Error() != nil {
			log.Printf("MQTT subscribe error: %v", token.Error())
		} else {
			log.Printf("subscribed to %q (qos=%d)", cfg.MQTTTopic, cfg.MQTTQoS)
		}
	}

	opts.OnConnectionLost = func(_ mqtt.Client, err error) {
		log.Printf("MQTT connection lost: %v", err)
	}

	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		log.Fatalf("MQTT connect failed: %v", token.Error())
	}

	// graceful shutdown
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	<-ctx.Done()
	log.Printf("shutting down...")
	client.Disconnect(250)
}

func handleMessage(cfg Config, writeAPI writeBlocking, msg mqtt.Message) {
	// Try parsing payload as Telemetry JSON
	var t Telemetry
	if err := json.Unmarshal(msg.Payload(), &t); err != nil {
		// fallback: if sensor_id not in payload, infer from topic
		sid, terr := parseSensorIDFromTopic(msg.Topic())
		if terr != nil {
			log.Printf("drop: bad json and can't infer sensor id (topic=%q): %v", msg.Topic(), err)
			return
		}
		// try a simpler payload: {"temperature":..,"humidity":..,"ts":"..."}
		type simple struct {
			Temperature float64 `json:"temperature"`
			Humidity    float64 `json:"humidity"`
			TS          string  `json:"ts"`
		}
		var s simple
		if err2 := json.Unmarshal(msg.Payload(), &s); err2 != nil {
			log.Printf("drop: invalid payload (topic=%q): %v", msg.Topic(), err2)
			return
		}
		t.SensorID = sid
		t.Temperature = s.Temperature
		t.Humidity = s.Humidity
		if strings.TrimSpace(s.TS) == "" {
			t.TS = time.Now().UTC()
		} else {
			parsed, err3 := time.Parse(time.RFC3339, s.TS)
			if err3 != nil {
				t.TS = time.Now().UTC()
			} else {
				t.TS = parsed.UTC()
			}
		}
	}

	if t.SensorID == "" {
		// last attempt from topic
		sid, err := parseSensorIDFromTopic(msg.Topic())
		if err != nil {
			log.Printf("drop: missing sensor_id and can't infer from topic=%q", msg.Topic())
			return
		}
		t.SensorID = sid
	}

	// Filter: only 3 sensors (or whatever list provided)
	if !cfg.SensorIDs[t.SensorID] {
		log.Printf("ignore: sensor_id=%q not in SENSOR_IDS", t.SensorID)
		return
	}

	// Build Influx point
	p := write.NewPoint(
		cfg.InfluxMeas,
		map[string]string{
			"sensor_id": t.SensorID,
			"topic":     msg.Topic(),
		},
		map[string]interface{}{
			"temperature": t.Temperature,
			"humidity":    t.Humidity,
		},
		t.TS,
	)

	// Write with a short timeout
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := writeAPI.WritePoint(ctx, p); err != nil {
		log.Printf("influx write error: %v", err)
		return
	}

	log.Printf("wrote: sensor=%s temp=%.2f hum=%.2f ts=%s",
		t.SensorID, t.Temperature, t.Humidity, t.TS.Format(time.RFC3339))
}
