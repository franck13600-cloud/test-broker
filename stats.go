package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
)

// Format d'un message :  "BLD1" | producerID u32 | seq u64 | sendUnixNano i64 | padding aléatoire
const headerSize = 24

var magic = [4]byte{'B', 'L', 'D', '1'}

var padding = func() []byte {
	b := make([]byte, 1<<20)
	_, _ = rand.Read(b)
	return b
}()

func buildPayload(size int, ts time.Time, id uint32, seq uint64) []byte {
	b := make([]byte, size)
	copy(b, magic[:])
	binary.BigEndian.PutUint32(b[4:], id)
	binary.BigEndian.PutUint64(b[8:], seq)
	binary.BigEndian.PutUint64(b[16:], uint64(ts.UnixNano()))
	off := int(seq * 7919 % uint64(len(padding)/2)) // contenu variable (évite une compression triviale)
	copy(b[headerSize:], padding[off:])
	return b
}

func parseTimestamp(b []byte) (time.Time, bool) {
	if len(b) < headerSize || [4]byte(b[:4]) != magic {
		return time.Time{}, false
	}
	return time.Unix(0, int64(binary.BigEndian.Uint64(b[16:]))), true
}

// ----------------------------------------------------------------------------

type Stats struct {
	cfg     Config
	warmup  time.Duration
	startAt time.Time
	pubEnd  time.Time

	sent, sentBytes, sendErr atomic.Int64
	acked, ackErr            atomic.Int64
	received, recvBytes      atomic.Int64
	foreign                  atomic.Int64

	mu      sync.Mutex
	ackHist *hdrhistogram.Histogram // µs
	e2eHist *hdrhistogram.Histogram // µs
	ivAck   *hdrhistogram.Histogram
	ivE2E   *hdrhistogram.Histogram
	lastErr string
}

func newHist() *hdrhistogram.Histogram { return hdrhistogram.New(1, 60_000_000, 3) } // 1µs .. 60s

func newStats(cfg Config) *Stats {
	return &Stats{cfg: cfg, warmup: cfg.Warmup, ackHist: newHist(), e2eHist: newHist(), ivAck: newHist(), ivE2E: newHist()}
}

func (s *Stats) start()   { s.startAt = time.Now() }
func (s *Stats) stopPub() { s.pubEnd = time.Now() }

func (s *Stats) inWarmup() bool { return s.warmup > 0 && time.Since(s.startAt) < s.warmup }

func (s *Stats) onSent(n int) { s.sent.Add(1); s.sentBytes.Add(int64(n)) }
func (s *Stats) onSendErr()   { s.sendErr.Add(1) }

func (s *Stats) onAck(sentAt time.Time, err error) {
	if err != nil {
		s.ackErr.Add(1)
		s.mu.Lock()
		s.lastErr = err.Error()
		s.mu.Unlock()
		return
	}
	s.acked.Add(1)
	if s.inWarmup() {
		return
	}
	us := time.Since(sentAt).Microseconds()
	s.mu.Lock()
	_ = s.ackHist.RecordValue(us)
	_ = s.ivAck.RecordValue(us)
	s.mu.Unlock()
}

func (s *Stats) onReceive(b []byte) {
	s.received.Add(1)
	s.recvBytes.Add(int64(len(b)))
	ts, ok := parseTimestamp(b)
	if !ok {
		s.foreign.Add(1)
		return
	}
	if s.startAt.IsZero() || s.inWarmup() {
		return
	}
	us := time.Since(ts).Microseconds()
	if us < 0 {
		us = 0
	}
	s.mu.Lock()
	_ = s.e2eHist.RecordValue(us)
	_ = s.ivE2E.RecordValue(us)
	s.mu.Unlock()
}

func (s *Stats) reportLoop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	var pSent, pAck, pRecv int64
	last := time.Now()
	fmt.Printf("%8s %10s %10s %10s %8s %10s %10s %10s %10s\n",
		"t", "pub/s", "ack/s", "recv/s", "errs", "ack p50", "ack p99", "e2e p50", "e2e p99")
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			dt := now.Sub(last).Seconds()
			last = now
			sent, ack, recv := s.sent.Load(), s.acked.Load(), s.received.Load()
			s.mu.Lock()
			a50, a99 := s.ivAck.ValueAtQuantile(50), s.ivAck.ValueAtQuantile(99)
			e50, e99 := s.ivE2E.ValueAtQuantile(50), s.ivE2E.ValueAtQuantile(99)
			s.ivAck.Reset()
			s.ivE2E.Reset()
			s.mu.Unlock()
			fmt.Printf("%8s %10.0f %10.0f %10.0f %8d %10s %10s %10s %10s\n",
				time.Since(s.startAt).Truncate(time.Second),
				float64(sent-pSent)/dt, float64(ack-pAck)/dt, float64(recv-pRecv)/dt,
				s.sendErr.Load()+s.ackErr.Load(),
				usStr(a50), usStr(a99), usStr(e50), usStr(e99))
			pSent, pAck, pRecv = sent, ack, recv
		}
	}
}

func usStr(us int64) string {
	if us == 0 {
		return "-"
	}
	return (time.Duration(us) * time.Microsecond).String()
}

// ----------------------------------------------------------------------------

type Latency struct {
	Count       int64            `json:"count"`
	MinUs       int64            `json:"min_us"`
	MeanUs      float64          `json:"mean_us"`
	MaxUs       int64            `json:"max_us"`
	Percentiles map[string]int64 `json:"percentiles_us"`
}

func latencyOf(h *hdrhistogram.Histogram) Latency {
	l := Latency{Count: h.TotalCount(), MinUs: h.Min(), MeanUs: h.Mean(), MaxUs: h.Max(),
		Percentiles: map[string]int64{}}
	for _, q := range []float64{50, 90, 95, 99, 99.9, 99.99} {
		l.Percentiles[fmt.Sprintf("p%g", q)] = h.ValueAtQuantile(q)
	}
	return l
}

type Report struct {
	Config     Config  `json:"config"`
	PubSeconds float64 `json:"publish_seconds"`
	Sent       int64   `json:"sent"`
	SendErrors int64   `json:"send_errors"`
	Acked      int64   `json:"acked"`
	AckErrors  int64   `json:"ack_errors"`
	Received   int64   `json:"received"`
	Foreign    int64   `json:"foreign_messages"`
	PubRate    float64 `json:"publish_rate_msg_s"`
	PubMBs     float64 `json:"publish_throughput_mb_s"`
	RecvRate   float64 `json:"receive_rate_msg_s"`
	RecvMBs    float64 `json:"receive_throughput_mb_s"`
	AckLatency Latency `json:"ack_latency"`
	E2ELatency Latency `json:"e2e_latency"`
	LastError  string  `json:"last_error,omitempty"`
}

func (s *Stats) final(cfg Config) Report {
	pubDur := s.pubEnd.Sub(s.startAt).Seconds()
	totDur := time.Since(s.startAt).Seconds()
	s.mu.Lock()
	defer s.mu.Unlock()
	r := Report{
		Config: cfg, PubSeconds: pubDur,
		Sent: s.sent.Load(), SendErrors: s.sendErr.Load(),
		Acked: s.acked.Load(), AckErrors: s.ackErr.Load(),
		Received: s.received.Load(), Foreign: s.foreign.Load(),
		AckLatency: latencyOf(s.ackHist), E2ELatency: latencyOf(s.e2eHist),
		LastError: s.lastErr,
	}
	r.PubRate = float64(r.Sent) / pubDur
	r.PubMBs = float64(s.sentBytes.Load()) / pubDur / 1e6
	r.RecvRate = float64(r.Received) / totDur
	r.RecvMBs = float64(s.recvBytes.Load()) / totDur / 1e6
	return r
}

func (r Report) print() {
	fmt.Println("\n================ RÉSULTAT ================")
	fmt.Printf("Publication   : %d envoyés (%d erreurs envoi), %d acquittés (%d erreurs ack) en %.1fs\n",
		r.Sent, r.SendErrors, r.Acked, r.AckErrors, r.PubSeconds)
	fmt.Printf("Débit pub     : %.0f msg/s  |  %.2f MB/s\n", r.PubRate, r.PubMBs)
	fmt.Printf("Réception     : %d reçus (%d hors format)  |  %.0f msg/s  |  %.2f MB/s\n",
		r.Received, r.Foreign, r.RecvRate, r.RecvMBs)
	if r.Config.Mode == "pubsub" && r.Acked > 0 {
		exp := r.Acked * int64(fanout(r.Config))
		loss := exp - r.Received
		fmt.Printf("Attendus      : %d  |  manquants : %d (%.3f%%)\n", exp, loss, 100*float64(loss)/float64(exp))
	}
	printLat("Latence ack   ", r.AckLatency)
	printLat("Latence e2e   ", r.E2ELatency)
	if r.LastError != "" {
		fmt.Println("Dernière erreur:", r.LastError)
	}
}

// fanout = nombre de copies reçues par message publié.
func fanout(c Config) int {
	if c.Broker == "nats" && !c.JetStream && c.Queue == "" {
		return c.Consumers // NATS core sans queue group : chaque abonné reçoit tout
	}
	return 1 // groupe Kafka / queue NATS / consumer JetStream partagé
}

func printLat(name string, l Latency) {
	if l.Count == 0 {
		return
	}
	p := l.Percentiles
	fmt.Printf("%s: n=%d moy=%s p50=%s p90=%s p99=%s p99.9=%s max=%s\n", name, l.Count,
		usStr(int64(l.MeanUs)), usStr(p["p50"]), usStr(p["p90"]), usStr(p["p99"]), usStr(p["p99.9"]), usStr(l.MaxUs))
}

func (r Report) writeJSON(path string) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}
