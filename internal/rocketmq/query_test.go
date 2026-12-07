package rocketmq

import (
	"encoding/binary"
	"encoding/hex"
	"net"
	"testing"
)

// buildOffsetMsgID mirrors MessageDecoder.createMessageId so the test does
// not depend on a broker: hex(storeIP | port BE32 | commitLogOffset BE64).
func buildOffsetMsgID(t *testing.T, ip net.IP, port uint32, offset uint64) string {
	t.Helper()
	raw := make([]byte, 0, len(ip)+4+8)
	raw = append(raw, ip...)
	raw = binary.BigEndian.AppendUint32(raw, port)
	raw = binary.BigEndian.AppendUint64(raw, offset)
	return hex.EncodeToString(raw)
}

func TestDecodeMessageIDIPv4(t *testing.T) {
	id := buildOffsetMsgID(t, net.IPv4(10, 12, 1, 7).To4(), 10911, 12467)
	if len(id) != 32 {
		t.Fatalf("IPv4 offsetMsgId must be 32 hex chars, got %d", len(id))
	}
	addr, port, offset, err := DecodeMessageID(id)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if want := net.JoinHostPort("10.12.1.7", "10911"); addr != want {
		t.Fatalf("addr = %q, want %q", addr, want)
	}
	if port != 10911 {
		t.Fatalf("port = %d, want 10911", port)
	}
	if offset != 12467 {
		t.Fatalf("offset = %d, want 12467", offset)
	}
}

func TestDecodeMessageIDIPv6(t *testing.T) {
	ip := net.ParseIP("2001:db8::1").To16()
	id := buildOffsetMsgID(t, ip, 10911, 649)
	if len(id) != 56 {
		t.Fatalf("IPv6 offsetMsgId must be 56 hex chars (28 bytes), got %d", len(id))
	}
	addr, _, offset, err := DecodeMessageID(id)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if want := net.JoinHostPort("2001:db8::1", "10911"); addr != want {
		t.Fatalf("addr = %q, want %q", addr, want)
	}
	if offset != 649 {
		t.Fatalf("offset = %d, want 649", offset)
	}
}

func TestDecodeMessageIDErrors(t *testing.T) {
	cases := map[string]string{
		"非法 hex":    "zz0102030400002a9f00000000000030b3",
		"长度不符 IPv4": "0102030400002a9f00000000000030",
		"长度不符 IPv6": "0102030400002a9f",
		"空字符串":      "",
	}
	for name, id := range cases {
		t.Run(name, func(t *testing.T) {
			if _, _, _, err := DecodeMessageID(id); err == nil {
				t.Fatalf("expected error for %s", name)
			}
		})
	}
}
