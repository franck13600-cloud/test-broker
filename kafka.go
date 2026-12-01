package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type kafkaBackend struct{ cfg Config }

func (b *kafkaBackend) seeds() []string { return strings.Split(b.cfg.URL, ",") }

func (b *kafkaBackend) Setup(ctx context.Context) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(b.seeds()...))
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	if err := cl.Ping(ctx); err != nil {
		return fmt.Errorf("broker injoignable: %w", err)
	}
	if !b.cfg.CreateTopic {
		return nil
	}
	res, err := adm.CreateTopic(ctx, int32(b.cfg.Partitions), int16(b.cfg.Replication), nil, b.cfg.Topic)
	if err != nil {
		return err
	}
	if res.Err != nil && !errors.Is(res.Err, kerr.TopicAlreadyExists) {
		return res.Err
	}
	return nil
}

func (b *kafkaBackend) Close() error { return nil }

// --- Producteur ---

type kafkaProducer struct{ cl *kgo.Client }

func (b *kafkaBackend) NewProducer(id int) (Producer, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(b.seeds()...),
		kgo.ClientID(fmt.Sprintf("brokerload-pub-%d", id)),
		kgo.DefaultProduceTopic(b.cfg.Topic),
		kgo.ProducerLinger(b.cfg.Linger),
		kgo.MaxBufferedRecords(b.cfg.MaxInFlight),
	}
	switch b.cfg.Acks {
	case "0":
		opts = append(opts, kgo.RequiredAcks(kgo.NoAck()), kgo.DisableIdempotentWrite())
	case "1":
		opts = append(opts, kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite())
	default:
		opts = append(opts, kgo.RequiredAcks(kgo.AllISRAcks()))
	}
	switch b.cfg.Compression {
	case "gzip":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.GzipCompression()))
	case "snappy":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.SnappyCompression()))
	case "lz4":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.Lz4Compression()))
	case "zstd":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.ZstdCompression()))
	default:
		opts = append(opts, kgo.ProducerBatchCompression(kgo.NoCompression()))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &kafkaProducer{cl: cl}, nil
}

func (p *kafkaProducer) Publish(ctx context.Context, payload []byte, onAck func(error)) error {
	// Pas de clé : partitionnement "sticky" réparti sur toutes les partitions.
	p.cl.Produce(context.Background(), &kgo.Record{Value: payload}, func(_ *kgo.Record, err error) { onAck(err) })
	return nil
}

func (p *kafkaProducer) Flush(ctx context.Context) error { return p.cl.Flush(ctx) }
func (p *kafkaProducer) Close() error                    { p.cl.Close(); return nil }

// --- Consommateur (membre d'un consumer group) ---

type kafkaConsumer struct{ cl *kgo.Client }

func (b *kafkaBackend) NewConsumer(id int) (Consumer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(b.seeds()...),
		kgo.ClientID(fmt.Sprintf("brokerload-sub-%d", id)),
		kgo.ConsumerGroup(b.cfg.Group),
		kgo.ConsumeTopics(b.cfg.Topic),
		// groupe neuf : on démarre aux messages postérieurs au lancement (pas de perte pendant le rebalance)
		kgo.ConsumeResetOffset(kgo.NewOffset().AfterMilli(b.cfg.startMs)),
		kgo.FetchMaxWait(100*time.Millisecond),
	)
	if err != nil {
		return nil, err
	}
	return &kafkaConsumer{cl: cl}, nil
}

func (c *kafkaConsumer) Run(ctx context.Context, onMsg func([]byte)) error {
	for {
		fs := c.cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		for _, e := range fs.Errors() {
			if !errors.Is(e.Err, context.Canceled) {
				return fmt.Errorf("fetch %s/%d: %w", e.Topic, e.Partition, e.Err)
			}
		}
		fs.EachRecord(func(r *kgo.Record) { onMsg(r.Value) })
	}
}

func (c *kafkaConsumer) Close() error { c.cl.Close(); return nil }
