package tests

import (
	"testing"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/broker"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/config"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/metrics"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/protocol"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/queue"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/storage"

	"bytes"
	"time"
)

func BenchmarkFIFOEnqueue(b *testing.B) {
	q := queue.NewFIFO(1024)
	msg := message.New("bench", []byte("payload"))

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q.Enqueue(msg)
	}
}

func BenchmarkFIFODequeue(b *testing.B) {
	q := queue.NewFIFO(1024)
	for i := 0; i < b.N; i++ {
		q.Enqueue(message.New("bench", []byte("payload")))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q.Dequeue()
	}
}

func BenchmarkPriorityEnqueue(b *testing.B) {
	pq := queue.NewPriority(b.N + 1)
	msg := message.NewWithPriority("bench", []byte("payload"), message.PriorityNormal)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pq.Enqueue(msg)
	}
}

func BenchmarkRingBufferWrite(b *testing.B) {
	rb := queue.NewRingBuffer(1 << 20)
	msg := message.New("bench", []byte("payload"))

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if rb.IsFull() {
			rb.Read()
		}
		rb.Write(msg)
	}
}

func BenchmarkProtocolEncodeDecode(b *testing.B) {
	msg := message.New("benchmark.topic", []byte("benchmark payload data"))
	msg.SetHeader("key", "value")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		encoded := protocol.EncodePublish(msg)
		protocol.DecodePublish(encoded)
	}
}

func BenchmarkFrameWriteRead(b *testing.B) {
	payload := []byte("benchmark frame payload")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var buf bytes.Buffer
		frame := protocol.NewFrame(protocol.CmdPublish, payload)
		protocol.WriteFrame(&buf, frame)
		protocol.ReadFrame(&buf)
	}
}

func BenchmarkBrokerPublish(b *testing.B) {
	br := broker.New(&config.BrokerConfig{
		MaxTopics:         100,
		MaxPartitions:     16,
		DefaultPartitions: 4,
		MaxSubscribers:    1000,
		MessageTTL:        time.Hour,
		CleanupInterval:   time.Minute,
	})
	defer br.Close()
	br.CreateTopic("bench", 4)
	msg := message.New("bench", []byte("payload"))

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		br.Publish("bench", msg)
	}
}

func BenchmarkWALAppend(b *testing.B) {
	dir := b.TempDir()
	wal, _ := storage.NewWAL(dir, 1<<30)
	defer wal.Close()

	rec := &storage.WALRecord{
		Type:  storage.RecordPut,
		Key:   []byte("bench-key"),
		Value: []byte("bench-value-data"),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wal.Append(rec)
	}
}

func BenchmarkCounterInc(b *testing.B) {
	c := metrics.NewCounter("bench", nil)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Inc()
	}
}

func BenchmarkHistogramObserve(b *testing.B) {
	h := metrics.NewHistogram("bench", metrics.DefaultBuckets(), nil)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		h.Observe(float64(i))
	}
}

func BenchmarkMessageNew(b *testing.B) {
	for i := 0; i < b.N; i++ {
		message.New("benchmark", []byte("test payload"))
	}
}