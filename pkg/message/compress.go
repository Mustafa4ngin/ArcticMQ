package message

import (
	"bytes"
	"compress/flate"
	"errors"
	"io"
	"sync"
)

var (
	ErrCompressionFailed   = errors.New("compression failed")
	ErrDecompressionFailed = errors.New("decompression failed")
)

// CompressionLevel defines the compression quality.
type CompressionLevel int

const (
	CompressionNone    CompressionLevel = 0
	CompressionFast    CompressionLevel = 1
	CompressionDefault CompressionLevel = 6
	CompressionBest    CompressionLevel = 9
)

// Compressor handles message payload compression and decompression.
type Compressor struct {
	mu    sync.Mutex
	level int
	pool  sync.Pool
}

// NewCompressor creates a new compressor with the given level.
func NewCompressor(level CompressionLevel) *Compressor {
	flateLevel := int(level)
	if flateLevel < flate.NoCompression || flateLevel > flate.BestCompression {
		flateLevel = flate.DefaultCompression
	}

	c := &Compressor{
		level: flateLevel,
	}
	c.pool = sync.Pool{
		New: func() interface{} {
			var buf bytes.Buffer
			return &buf
		},
	}
	return c
}

// Compress compresses the given data.
func (c *Compressor) Compress(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return data, nil
	}

	buf := c.pool.Get().(*bytes.Buffer)
	defer func() {
		buf.Reset()
		c.pool.Put(buf)
	}()

	w, err := flate.NewWriter(buf, c.level)
	if err != nil {
		return nil, ErrCompressionFailed
	}

	if _, err := w.Write(data); err != nil {
		w.Close()
		return nil, ErrCompressionFailed
	}

	if err := w.Close(); err != nil {
		return nil, ErrCompressionFailed
	}

	result := make([]byte, buf.Len())
	copy(result, buf.Bytes())
	return result, nil
}

// Decompress decompresses the given data.
func (c *Compressor) Decompress(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return data, nil
	}

	r := flate.NewReader(bytes.NewReader(data))
	defer r.Close()

	buf := c.pool.Get().(*bytes.Buffer)
	defer func() {
		buf.Reset()
		c.pool.Put(buf)
	}()

	if _, err := io.Copy(buf, r); err != nil {
		return nil, ErrDecompressionFailed
	}

	result := make([]byte, buf.Len())
	copy(result, buf.Bytes())
	return result, nil
}

// CompressMessage compresses a message's payload in-place.
func (c *Compressor) CompressMessage(msg *Message) error {
	if len(msg.Payload) == 0 {
		return nil
	}

	compressed, err := c.Compress(msg.Payload)
	if err != nil {
		return err
	}

	// Only replace if compression actually saves space
	if len(compressed) < len(msg.Payload) {
		msg.Payload = compressed
		msg.SetHeader("x-compressed", "flate")
		msg.SetHeader("x-original-size", itoa(len(msg.Payload)))
	}
	return nil
}

// DecompressMessage decompresses a message's payload.
func (c *Compressor) DecompressMessage(msg *Message) error {
	if _, ok := msg.GetHeader("x-compressed"); !ok {
		return nil
	}

	decompressed, err := c.Decompress(msg.Payload)
	if err != nil {
		return err
	}

	msg.Payload = decompressed
	delete(msg.Headers, "x-compressed")
	delete(msg.Headers, "x-original-size")
	return nil
}

// Ratio returns the compression ratio for given input/output sizes.
func Ratio(original, compressed int) float64 {
	if original == 0 {
		return 0
	}
	return 1 - float64(compressed)/float64(original)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	pos := len(buf) - 1
	neg := false
	if n < 0 {
		neg = true
		n = -n
	}
	for n > 0 {
		buf[pos] = byte('0' + n%10)
		pos--
		n /= 10
	}
	if neg {
		buf[pos] = '-'
		pos--
	}
	return string(buf[pos+1:])
}