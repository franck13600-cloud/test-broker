// brokerload : bouchon de test / injecteur de charge pour brokers de messages (NATS, Kafka).
//
// Il simule N producteurs et M consommateurs, contrôle le débit et la taille des
// messages, et mesure le débit réel, les erreurs, la latence d'acquittement
// (publish -> ack) et la latence de bout en bout (publish -> réception).
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

type Config struct {
	Broker      string
	URL         string
	Mode        string
	Topic       string
	Producers   int
	Consumers   int
	Rate        float64
	Size        int
	Duration    time.Duration
	Warmup      time.Duration
	Drain       time.Duration
	Interval    time.Duration
	MaxInFlight int
	JSONOut     string

	// NATS
	JetStream bool
	Queue     string

	// Kafka
	Acks        string
	Partitions  int
	Replication int
	Group       string
	Compression string
	Linger      time.Duration
	CreateTopic bool

	startMs int64
}

// Producer publie des messages ; onAck est appelé (éventuellement de manière
// asynchrone) quand le broker a acquitté (ou refusé) le message.
type Producer interface {
	Publish(ctx context.Context, payload []byte, onAck func(err error)) error
	Flush(ctx context.Context) error
	Close() error
}

// Consumer consomme jusqu'à annulation du contexte et appelle onMsg pour chaque message.
type Consumer interface {
	Run(ctx context.Context, onMsg func(payload []byte)) error
	Close() error
}

type Backend interface {
	Setup(ctx context.Context) error
	NewProducer(id int) (Producer, error)
	NewConsumer(id int) (Consumer, error)
	Close() error
}

func main() {
	cfg := Config{}
	flag.StringVar(&cfg.Broker, "broker", "nats", "broker cible : nats | kafka")
	flag.StringVar(&cfg.URL, "url", "", "adresse(s) du broker (défaut nats://127.0.0.1:4222 ou 127.0.0.1:9092), séparées par des virgules")
	flag.StringVar(&cfg.Mode, "mode", "pubsub", "pub | sub | pubsub")
	flag.StringVar(&cfg.Topic, "topic", "bench.load", "sujet NATS / topic Kafka")
	flag.IntVar(&cfg.Producers, "producers", 4, "nombre de producteurs concurrents")
	flag.IntVar(&cfg.Consumers, "consumers", 1, "nombre de consommateurs concurrents")
	flag.Float64Var(&cfg.Rate, "rate", 10000, "débit cible total en msg/s (0 = maximum)")
	flag.IntVar(&cfg.Size, "size", 512, "taille des messages en octets (min 16)")
	flag.DurationVar(&cfg.Duration, "duration", 30*time.Second, "durée de l'injection")
	flag.DurationVar(&cfg.Warmup, "warmup", 0, "durée de chauffe exclue des statistiques de latence")
	flag.DurationVar(&cfg.Drain, "drain", 3*time.Second, "temps laissé aux consommateurs après l'arrêt des producteurs")
	flag.DurationVar(&cfg.Interval, "interval", time.Second, "période d'affichage des statistiques")
	flag.IntVar(&cfg.MaxInFlight, "max-inflight", 10000, "messages max non acquittés par producteur (asynchrone)")
	flag.StringVar(&cfg.JSONOut, "json", "", "écrit le rapport final en JSON dans ce fichier")

	flag.BoolVar(&cfg.JetStream, "jetstream", false, "NATS : utiliser JetStream (persistance + ack)")
	flag.StringVar(&cfg.Queue, "queue", "", "NATS core : groupe de queue (sinon fan-out vers chaque consommateur)")

	flag.StringVar(&cfg.Acks, "acks", "all", "Kafka : acks = 0 | 1 | all")
	flag.IntVar(&cfg.Partitions, "partitions", 6, "Kafka : nombre de partitions si création du topic")
	flag.IntVar(&cfg.Replication, "replication", 1, "Kafka : facteur de réplication si création du topic")
	flag.StringVar(&cfg.Group, "group", "", "Kafka : consumer group / NATS JetStream : consumer durable (défaut : nom unique par exécution)")
	flag.StringVar(&cfg.Compression, "compression", "none", "Kafka : none | gzip | snappy | lz4 | zstd")
	flag.DurationVar(&cfg.Linger, "linger", 5*time.Millisecond, "Kafka : linger producteur")
	flag.BoolVar(&cfg.CreateTopic, "create-topic", true, "créer le topic/stream s'il n'existe pas")
	flag.Parse()

	if err := run(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "erreur:", err)
		os.Exit(1)
	}
}

func run(cfg Config) error {
	if cfg.Size < headerSize {
		cfg.Size = headerSize
	}
	cfg.startMs = time.Now().UnixMilli()
	if cfg.Group == "" {
		cfg.Group = fmt.Sprintf("brokerload-%d", time.Now().Unix())
	}
	doPub := cfg.Mode == "pub" || cfg.Mode == "pubsub"
	doSub := cfg.Mode == "sub" || cfg.Mode == "pubsub"
	if !doPub && !doSub {
		return fmt.Errorf("mode inconnu %q", cfg.Mode)
	}

	var be Backend
	switch strings.ToLower(cfg.Broker) {
	case "nats":
		if cfg.URL == "" {
			cfg.URL = "nats://127.0.0.1:4222"
		}
		be = &natsBackend{cfg: cfg}
	case "kafka":
		if cfg.URL == "" {
			cfg.URL = "127.0.0.1:9092"
		}
		be = &kafkaBackend{cfg: cfg}
	default:
		return fmt.Errorf("broker inconnu %q", cfg.Broker)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := be.Setup(ctx); err != nil {
		return fmt.Errorf("setup: %w", err)
	}
	defer be.Close()

	st := newStats(cfg)
	fmt.Printf("brokerload | broker=%s url=%s mode=%s topic=%s producers=%d consumers=%d rate=%s size=%dB duration=%s\n",
		cfg.Broker, cfg.URL, cfg.Mode, cfg.Topic, cfg.Producers, cfg.Consumers, rateStr(cfg.Rate), cfg.Size, cfg.Duration)

	// --- Consommateurs (démarrés en premier pour ne rien rater) ---
	subCtx, subCancel := context.WithCancel(ctx)
	defer subCancel()
	var subWG sync.WaitGroup
	if doSub {
		for i := 0; i < cfg.Consumers; i++ {
			c, err := be.NewConsumer(i)
			if err != nil {
				return fmt.Errorf("consumer %d: %w", i, err)
			}
			subWG.Add(1)
			go func(c Consumer) {
				defer subWG.Done()
				defer c.Close()
				if err := c.Run(subCtx, st.onReceive); err != nil && subCtx.Err() == nil {
					fmt.Fprintln(os.Stderr, "consumer:", err)
				}
			}(c)
		}
		time.Sleep(500 * time.Millisecond) // laisse le temps aux abonnements / rebalance
	}

	// --- Reporter périodique ---
	repCtx, repCancel := context.WithCancel(ctx)
	defer repCancel()
	repDone := make(chan struct{})
	go func() { st.reportLoop(repCtx, cfg.Interval); close(repDone) }()

	st.start()

	// --- Producteurs ---
	pubCtx, pubCancel := context.WithTimeout(ctx, cfg.Duration)
	defer pubCancel()
	var pubWG sync.WaitGroup
	if doPub {
		perProducer := cfg.Rate / float64(cfg.Producers)
		for i := 0; i < cfg.Producers; i++ {
			p, err := be.NewProducer(i)
			if err != nil {
				return fmt.Errorf("producer %d: %w", i, err)
			}
			pubWG.Add(1)
			go func(id int, p Producer) {
				defer pubWG.Done()
				defer p.Close()
				produceLoop(pubCtx, cfg, id, perProducer, p, st)
				fctx, c := context.WithTimeout(context.Background(), 10*time.Second)
				defer c()
				_ = p.Flush(fctx)
			}(i, p)
		}
	} else {
		<-pubCtx.Done()
	}
	pubWG.Wait()
	st.stopPub()

	if doSub && doPub && ctx.Err() == nil {
		drainUntil(ctx, st, cfg.Drain)
	}
	subCancel()
	subWG.Wait()
	repCancel()
	<-repDone

	rep := st.final(cfg)
	rep.print()
	if cfg.JSONOut != "" {
		if err := rep.writeJSON(cfg.JSONOut); err != nil {
			return err
		}
		fmt.Println("rapport JSON écrit dans", cfg.JSONOut)
	}
	return nil
}

// produceLoop envoie des messages à un rythme constant (ordonnancement en
// "open model" : l'horodatage est l'instant *prévu* d'envoi, ce qui évite le
// biais de "coordinated omission" quand le broker ralentit).
func produceLoop(ctx context.Context, cfg Config, id int, rate float64, p Producer, st *Stats) {
	sem := make(chan struct{}, cfg.MaxInFlight)
	var interval time.Duration
	if rate > 0 {
		interval = time.Duration(float64(time.Second) / rate)
	}
	next := time.Now()
	var seq uint64
	for ctx.Err() == nil {
		if interval > 0 {
			if d := time.Until(next); d > 0 {
				select {
				case <-ctx.Done():
					return
				case <-time.After(d):
				}
			}
		} else {
			next = time.Now()
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		payload := buildPayload(cfg.Size, next, uint32(id), seq)
		sentAt := next
		seq++
		err := p.Publish(ctx, payload, func(err error) {
			<-sem
			st.onAck(sentAt, err)
		})
		if err != nil {
			<-sem
			st.onSendErr()
		} else {
			st.onSent(len(payload))
		}
		next = next.Add(interval)
	}
}

func drainUntil(ctx context.Context, st *Stats, max time.Duration) {
	deadline := time.Now().Add(max)
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for time.Now().Before(deadline) {
		if a := st.acked.Load(); a > 0 && st.received.Load() >= a*int64(fanout(st.cfg)) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func rateStr(r float64) string {
	if r <= 0 {
		return "max"
	}
	return fmt.Sprintf("%.0f/s", r)
}
