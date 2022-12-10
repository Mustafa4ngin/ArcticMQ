package protocol

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

var (
	ErrFrameTooLarge  = errors.New("frame exceeds maximum size")
	ErrInvalidMagic   = errors.New("invalid frame magic bytes")
	ErrChecksumFailed = errors.New("frame checksum mismatch")
	ErrTruncatedFrame = errors.New("truncated frame data")
)

const (
	frameMagic     = 0xAC // ArcticMQ marker
	frameVersion   = 1
	frameHeaderLen = 12 // 1 (magic) + 1 (version) + 1 (flags) + 1 (cmd) + 4 (length) + 4 (crc)
	maxFrameSize   = 16 << 20 // 16 MB
)

type FrameFlags uint8

const (
	FlagCompressed FrameFlags = 1 << 0
	FlagBatch      FrameFlags = 1 << 1
	FlagAck        FrameFlags = 1 << 2
	FlagError      FrameFlags = 1 << 3
)

type Frame struct {
	Version  uint8
	Flags    FrameFlags
	Command  CommandType
	Payload  []byte
	Checksum uint32
}

func NewFrame(cmd CommandType, payload []byte) *Frame {
	return &Frame{
		Version: frameVersion,
		Command: cmd,
		Payload: payload,
	}
}

func NewFrameWithFlags(cmd CommandType, flags FrameFlags, payload []byte) *Frame {
	return &Frame{
		Version: frameVersion,
		Flags:   flags,
		Command: cmd,
		Payload: payload,
	}
}

func (f *Frame) HasFlag(flag FrameFlags) bool {
	return f.Flags&flag != 0
}

func (f *Frame) SetFlag(flag FrameFlags) {
	f.Flags |= flag
}

func (f *Frame) Size() int {
	return frameHeaderLen + len(f.Payload)
}

func WriteFrame(w io.Writer, f *Frame) error {
	if len(f.Payload) > maxFrameSize {
		return ErrFrameTooLarge
	}

	header := make([]byte, frameHeaderLen)
	header[0] = frameMagic
	header[1] = f.Version
	header[2] = byte(f.Flags)
	header[3] = byte(f.Command)
	binary.BigEndian.PutUint32(header[4:8], uint32(len(f.Payload)))

	crc := crc32.ChecksumIEEE(f.Payload)
	binary.BigEndian.PutUint32(header[8:12], crc)

	if _, err := w.Write(header); err != nil {
		return err
	}
	if len(f.Payload) > 0 {
		if _, err := w.Write(f.Payload); err != nil {
			return err
		}
	}
	return nil
}

func ReadFrame(r io.Reader) (*Frame, error) {
	header := make([]byte, frameHeaderLen)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}

	if header[0] != frameMagic {
		return nil, ErrInvalidMagic
	}

	f := &Frame{
		Version: header[1],
		Flags:   FrameFlags(header[2]),
		Command: CommandType(header[3]),
	}

	payloadLen := binary.BigEndian.Uint32(header[4:8])
	f.Checksum = binary.BigEndian.Uint32(header[8:12])

	if payloadLen > maxFrameSize {
		return nil, ErrFrameTooLarge
	}

	if payloadLen > 0 {
		f.Payload = make([]byte, payloadLen)
		if _, err := io.ReadFull(r, f.Payload); err != nil {
			return nil, ErrTruncatedFrame
		}

		computed := crc32.ChecksumIEEE(f.Payload)
		if computed != f.Checksum {
			return nil, ErrChecksumFailed
		}
	}

	return f, nil
}