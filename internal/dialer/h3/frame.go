package h3

import (
	"io"
)

// HTTP/3 frame types (RFC 9114 Section 7.2) and stream types (Section 6.2).
const (
	frameData     = 0x0
	frameHeaders  = 0x1
	frameSettings = 0x4

	streamControl = 0x0
	streamEncoder = 0x2
	streamDecoder = 0x3
)

// appendVarint appends a QUIC variable-length integer (RFC 9000 Section 16).
func appendVarint(b []byte, v uint64) []byte {
	switch {
	case v < 1<<6:
		return append(b, byte(v))
	case v < 1<<14:
		return append(b, byte(v>>8)|0x40, byte(v))
	case v < 1<<30:
		return append(b, byte(v>>24)|0x80, byte(v>>16), byte(v>>8), byte(v))
	default:
		return append(b, byte(v>>56)|0xc0, byte(v>>48), byte(v>>40), byte(v>>32),
			byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
	}
}

func readVarint(r io.Reader) (uint64, error) {
	var b [8]byte
	if _, err := io.ReadFull(r, b[:1]); err != nil {
		return 0, err
	}
	n := 1 << (b[0] >> 6)
	if _, err := io.ReadFull(r, b[1:n]); err != nil {
		return 0, err
	}
	v := uint64(b[0] & 0x3f)
	for i := 1; i < n; i++ {
		v = v<<8 | uint64(b[i])
	}
	return v, nil
}

func writeFrame(w io.Writer, typ uint64, payload []byte) error {
	var hdr []byte
	hdr = appendVarint(hdr, typ)
	hdr = appendVarint(hdr, uint64(len(payload)))
	if _, err := w.Write(hdr); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

func readFrameHeader(r io.Reader) (typ, length uint64, err error) {
	if typ, err = readVarint(r); err != nil {
		return 0, 0, err
	}
	if length, err = readVarint(r); err != nil {
		return 0, 0, err
	}
	return typ, length, nil
}

func discard(r io.Reader, n uint64) error {
	_, err := io.CopyN(io.Discard, r, int64(n))
	return err
}
