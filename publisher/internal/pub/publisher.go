package pub

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
)

type Telemetry struct {
	Feed  string    `json:"feed"`
	Value float64   `json:"value"`
	Ts    time.Time `json:"ts"`
}

type Generator func(t0 time.Time, i uint64) float64

type Config struct {
	NATSURL     string
	Feed        string
	SubjectPref string
	Stream      string
	Period      time.Duration
	MaxAge      time.Duration
	Storage     nats.StorageType
	Replicas    int
	Pattern     string
	Amplitude   float64
	FrequencyHz float64
	NoiseStdDev float64
	Seed        int64
}

func ParseFlags() Config {
	var cfg Config
	// Defaults via env with sane fallbacks
	defaultNATS := getenv("NATS_URL", "nats://127.0.0.1:4222")
	defaultFeed := getenv("FEED", "sensor-a")
	defaultPattern := getenv("PATTERN", "sine") // sine|walk|random
	defaultPeriod := getenvDur("PERIOD", time.Second)
	defaultSubjectPref := getenv("SUBJECT_PREFIX", "telemetry")
	defaultStream := getenv("STREAM", "TELEMETRY")
	defaultMaxAge := getenvDur("STREAM_MAX_AGE", 24*time.Hour)
	defaultReplicas := getenvInt("STREAM_REPLICAS", 1)
	defaultAmp := getenvFloat("AMPLITUDE", 100)
	defaultFreq := getenvFloat("FREQ_HZ", 0.2)
	defaultNoise := getenvFloat("NOISE_STD", 0.5)
	defaultSeed := getenvInt64("SEED", time.Now().UnixNano())

	flag.StringVar(&cfg.NATSURL, "nats", defaultNATS, "NATS server url")
	flag.StringVar(&cfg.Feed, "feed", defaultFeed, "Feed name (e.g. sensor-a)")
	flag.StringVar(&cfg.Pattern, "pattern", defaultPattern, "Value pattern: sine|walk|random")
	flag.DurationVar(&cfg.Period, "period", defaultPeriod, "Publish period")
	flag.StringVar(&cfg.SubjectPref, "subject", defaultSubjectPref, "Subject prefix")
	flag.StringVar(&cfg.Stream, "stream", defaultStream, "JetStream stream name")
	flag.DurationVar(&cfg.MaxAge, "maxage", defaultMaxAge, "Stream MaxAge (history retention)")
	flag.IntVar(&cfg.Replicas, "replicas", defaultReplicas, "Stream replicas")
	flag.Float64Var(&cfg.Amplitude, "amp", defaultAmp, "Amplitude for sine/random")
	flag.Float64Var(&cfg.FrequencyHz, "freq", defaultFreq, "Sine frequency in Hz")
	flag.Float64Var(&cfg.NoiseStdDev, "noise", defaultNoise, "Noise standard deviation")
	flag.Int64Var(&cfg.Seed, "seed", defaultSeed, "RNG seed")

	flag.Parse()
	cfg.Storage = nats.FileStorage
	return cfg
}

func Run(cfg Config) error {
	log.Printf("publisher starting: feed=%s pattern=%s nats=%s period=%s", cfg.Feed, cfg.Pattern, cfg.NATSURL, cfg.Period)

	// Connect with sensible reconnects
	nc, err := nats.Connect(cfg.NATSURL,
		nats.Name("publisher-"+cfg.Feed),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2*time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, e error) {
			log.Printf("disconnected: %v", e)
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			log.Printf("reconnected to %s", nc.ConnectedUrl())
		}),
		nats.ClosedHandler(func(_ *nats.Conn) {
			log.Printf("connection closed")
		}),
	)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer nc.Drain()

	js, err := nc.JetStream()
	if err != nil {
		return fmt.Errorf("jetstream: %w", err)
	}

	if err := ensureStream(js, cfg); err != nil {
		return fmt.Errorf("ensureStream: %w", err)
	}

	gen := selectGenerator(cfg)
	subject := fmt.Sprintf("%s.%s", strings.TrimSuffix(cfg.SubjectPref, "."), cfg.Feed)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle SIGINT/SIGTERM
	go func() {
		ch := make(chan os.Signal, 2)
		signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
		<-ch
		log.Printf("shutdown signal received")
		cancel()
	}()

	rng := rand.New(rand.NewSource(cfg.Seed))
	var i uint64
	t0 := time.Now()
	ticker := time.NewTicker(cfg.Period)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			seq := atomic.AddUint64(&i, 1)
			val := gen(t0, seq)
			// add a touch of noise if configured
			if cfg.NoiseStdDev > 0 {
				val += rng.NormFloat64() * cfg.NoiseStdDev
			}

			msg := Telemetry{
				Feed:  cfg.Feed,
				Value: val,
				Ts:    time.Now().UTC(),
			}
			payload, _ := json.Marshal(msg)

			// de-dup id helpful for retries
			msgID := fmt.Sprintf("%s-%d", cfg.Feed, msg.Ts.UnixNano())
			_, err := js.Publish(subject, payload, nats.MsgId(msgID))
			if err != nil {
				log.Printf("publish error: %v", err)
				continue
			}
			// Optional: log every Nth message to avoid spam
			if seq%10 == 1 {
				log.Printf("published %s: value=%.3f", subject, msg.Value)
			}
		}
	}
}

func ensureStream(js nats.JetStreamContext, cfg Config) error {
	// if exists, we're good
	_, err := js.StreamInfo(cfg.Stream)
	if err == nil {
		return nil
	}
	// create new
	_, err = js.AddStream(&nats.StreamConfig{
		Name:     cfg.Stream,
		Subjects: []string{cfg.SubjectPref + ".*"},
		Storage:  cfg.Storage,
		MaxAge:   cfg.MaxAge,
		Replicas: cfg.Replicas,
	})
	if err != nil {
		// tolerate "already exists" races
		if !strings.Contains(strings.ToLower(err.Error()), "already") {
			return err
		}
	}
	return nil
}

func selectGenerator(cfg Config) Generator {
	switch strings.ToLower(cfg.Pattern) {
	case "walk":
		return randomWalk(cfg.Amplitude)
	case "random":
		return whiteNoise(cfg.Amplitude)
	default:
		return sine(cfg.Amplitude, cfg.FrequencyHz)
	}
}

func sine(amplitude, freqHz float64) Generator {
	// value = A * sin(2π f t) where t is seconds since start
	return func(t0 time.Time, i uint64) float64 {
		dt := time.Since(t0).Seconds()
		return amplitude * math.Sin(2*math.Pi*freqHz*dt)
	}
}

func randomWalk(step float64) Generator {
	var v float64
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	return func(_ time.Time, _ uint64) float64 {
		v += (rng.Float64()*2 - 1) * step
		return v
	}
}

func whiteNoise(maxAbs float64) Generator {
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	return func(_ time.Time, _ uint64) float64 {
		return (rng.Float64()*2 - 1) * maxAbs
	}
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getenvDur(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		d, err := time.ParseDuration(v)
		if err == nil {
			return d
		}
	}
	return def
}

func getenvInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		var out int
		_, err := fmt.Sscanf(v, "%d", &out)
		if err == nil {
			return out
		}
	}
	return def
}

func getenvInt64(key string, def int64) int64 {
	if v := os.Getenv(key); v != "" {
		var out int64
		_, err := fmt.Sscanf(v, "%d", &out)
		if err == nil {
			return out
		}
	}
	return def
}

func getenvFloat(key string, def float64) float64 {
	if v := os.Getenv(key); v != "" {
		var out float64
		_, err := fmt.Sscanf(v, "%f", &out)
		if err == nil {
			return out
		}
	}
	return def
}

// In case someone decides to ignore errors (they will).
func ignore(_ ...any) {}
