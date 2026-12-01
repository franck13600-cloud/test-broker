package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// natsBackend : NATS core (fire-and-forget, ack = flush serveur) ou JetStream (ack persistant).
type natsBackend struct {
	cfg    Config
	stream string
}

func (b *natsBackend) connect(name string) (*nats.Conn, error) {
	return nats.Connect(b.cfg.URL,
		nats.Name("brokerload-"+name),
		nats.MaxReconnects(-1),
		nats.ReconnectBufSize(64<<20),
	)
}

func (b *natsBackend) Setup(ctx context.Context) error {
	nc, err := b.connect("setup")
	if err != nil {
		return err
	}
	defer nc.Close()
	if !b.cfg.JetStream {
		return nil
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	b.stream = "BROKERLOAD"
	if !b.cfg.CreateTopic {
		name, err := js.StreamNameBySubject(ctx, b.cfg.Topic)
		if err != nil {
			return fmt.Errorf("aucun stream pour %s: %w", b.cfg.Topic, err)
		}
		b.stream = name
		return nil
	}
	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     b.stream,
		Subjects: []string{b.cfg.Topic},
		Storage:  jetstream.FileStorage,
		Replicas: b.cfg.Replication,
		MaxAge:   time.Hour,
		MaxBytes: 2 << 30,
		Discard:  jetstream.DiscardOld,
	})
	if err != nil {
		return err
	}
	if b.cfg.Mode != "pub" {
		_, err = js.CreateOrUpdateConsumer(ctx, b.stream, jetstream.ConsumerConfig{
			Durable:           b.cfg.Group,
			FilterSubject:     b.cfg.Topic,
			AckPolicy:         jetstream.AckNonePolicy,
			DeliverPolicy:     jetstream.DeliverNewPolicy,
			MaxAckPending:     -1,
			InactiveThreshold: 5 * time.Minute, // nettoyage automatique
		})
	}
	return err
}

func (b *natsBackend) Close() error { return nil }

// --- Producteur ---

type natsProducer struct {
	nc   *nats.Conn
	js   jetstream.JetStream
	subj string
	core *coreAcker
}

func (b *natsBackend) NewProducer(id int) (Producer, error) {
	nc, err := b.connect(fmt.Sprintf("pub-%d", id))
	if err != nil {
		return nil, err
	}
	p := &natsProducer{nc: nc, subj: b.cfg.Topic}
	if b.cfg.JetStream {
		p.js, err = jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(b.cfg.MaxInFlight))
		if err != nil {
			nc.Close()
			return nil, err
		}
	} else {
		p.core = newCoreAcker(nc)
	}
	return p, nil
}

func (p *natsProducer) Publish(ctx context.Context, payload []byte, onAck func(error)) error {
	if p.js == nil {
		if err := p.nc.Publish(p.subj, payload); err != nil {
			return err
		}
		p.core.add(onAck)
		return nil
	}
	f, err := p.js.PublishAsync(p.subj, payload)
	if err != nil {
		return err
	}
	go func() {
		select {
		case <-f.Ok():
			onAck(nil)
		case err := <-f.Err():
			onAck(err)
		}
	}()
	return nil
}

func (p *natsProducer) Flush(ctx context.Context) error {
	if p.js != nil {
		select {
		case <-p.js.PublishAsyncComplete():
		case <-ctx.Done():
			return ctx.Err()
		}
	} else {
		p.core.flushNow()
	}
	return p.nc.FlushWithContext(ctx)
}

func (p *natsProducer) Close() error {
	if p.core != nil {
		p.core.stop()
	}
	p.nc.Close()
	return nil
}

// coreAcker : NATS core n'a pas d'ack par message. On regroupe les callbacks et
// on les acquitte par un PING/PONG (Flush) périodique : l'"ack" signifie alors
// "le serveur a reçu et traité les octets".
type coreAcker struct {
	nc   *nats.Conn
	in   chan func(error)
	done chan struct{}
	kick chan chan struct{}
}

func newCoreAcker(nc *nats.Conn) *coreAcker {
	a := &coreAcker{nc: nc, in: make(chan func(error), 1<<16), done: make(chan struct{}), kick: make(chan chan struct{})}
	go a.loop()
	return a
}

func (a *coreAcker) add(cb func(error)) { a.in <- cb }

func (a *coreAcker) loop() {
	t := time.NewTicker(5 * time.Millisecond)
	defer t.Stop()
	var pending []func(error)
	flush := func() {
		if len(pending) == 0 {
			return
		}
		err := a.nc.FlushTimeout(5 * time.Second)
		for _, cb := range pending {
			cb(err)
		}
		pending = pending[:0]
	}
	for {
		select {
		case cb := <-a.in:
			pending = append(pending, cb)
		case <-t.C:
			flush()
		case w := <-a.kick:
			for len(a.in) > 0 {
				pending = append(pending, <-a.in)
			}
			flush()
			close(w)
		case <-a.done:
			for len(a.in) > 0 {
				pending = append(pending, <-a.in)
			}
			for _, cb := range pending {
				cb(errors.New("producteur fermé"))
			}
			return
		}
	}
}

func (a *coreAcker) flushNow() { w := make(chan struct{}); a.kick <- w; <-w }
func (a *coreAcker) stop()     { close(a.done) }

// --- Consommateur ---

type natsConsumer struct {
	b  *natsBackend
	nc *nats.Conn
}

func (b *natsBackend) NewConsumer(id int) (Consumer, error) {
	nc, err := b.connect(fmt.Sprintf("sub-%d", id))
	if err != nil {
		return nil, err
	}
	return &natsConsumer{b: b, nc: nc}, nil
}

func (c *natsConsumer) Run(ctx context.Context, onMsg func([]byte)) error {
	cfg := c.b.cfg
	if !cfg.JetStream {
		handler := func(m *nats.Msg) { onMsg(m.Data) }
		var sub *nats.Subscription
		var err error
		if cfg.Queue != "" {
			sub, err = c.nc.QueueSubscribe(cfg.Topic, cfg.Queue, handler)
		} else {
			sub, err = c.nc.Subscribe(cfg.Topic, handler)
		}
		if err != nil {
			return err
		}
		_ = sub.SetPendingLimits(-1, -1)
		<-ctx.Done()
		return sub.Unsubscribe()
	}
	js, err := jetstream.New(c.nc)
	if err != nil {
		return err
	}
	cons, err := js.Consumer(ctx, c.b.stream, cfg.Group)
	if err != nil {
		return err
	}
	cc, err := cons.Consume(func(m jetstream.Msg) { onMsg(m.Data()) },
		jetstream.PullMaxMessages(2000))
	if err != nil {
		return err
	}
	<-ctx.Done()
	cc.Stop()
	return nil
}

func (c *natsConsumer) Close() error { c.nc.Close(); return nil }
