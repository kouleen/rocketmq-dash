package rocketmq

import "testing"

// TestEncodeProperties verifies the wire layout produced by
// MessageDecoder.messageProperties2String (rocketmq-all-4.9.7):
// key1<SOH>value1<STX>key2<SOH>value2, with SOH=0x01 and STX=0x02.
func TestEncodeProperties(t *testing.T) {
	got := encodeProperties(map[string]string{
		"KEYS": "k-1 k-2",
		"TAGS": "LOGIN-TAG",
	})
	// Keys are lexicographically sorted (K < T), matching the broker-side
	// TreeMap property iteration.
	want := "KEYS\x01k-1 k-2\x02TAGS\x01LOGIN-TAG"
	if got != want {
		t.Fatalf("encodeProperties = %q, want %q", got, want)
	}
}

func TestEncodePropertiesEmpty(t *testing.T) {
	if got := encodeProperties(nil); got != "" {
		t.Fatalf("encodeProperties(nil) = %q, want empty string", got)
	}
	if got := encodeProperties(map[string]string{}); got != "" {
		t.Fatalf("encodeProperties(empty) = %q, want empty string", got)
	}
}

// TestEncodePropertiesRoundTrip mirrors MessageDecoder.string2messageProperties
// to prove the broker can parse the serialized form back.
func TestEncodePropertiesRoundTrip(t *testing.T) {
	src := map[string]string{
		"CLUSTER": "DefaultCluster",
		"KEYS":    "2060971496645332992",
		"TAGS":    "LOGIN-TAG",
	}
	encoded := encodeProperties(src)

	decoded := map[string]string{}
	start := 0
	for start < len(encoded) {
		stx := indexByte(encoded, '\x02', start)
		if stx < 0 {
			stx = len(encoded)
		}
		pair := encoded[start:stx]
		soh := indexByte(pair, '\x01', 0)
		if soh < 0 {
			t.Fatalf("malformed pair %q", pair)
		}
		decoded[pair[:soh]] = pair[soh+1:]
		start = stx + 1
	}
	for k, v := range src {
		if decoded[k] != v {
			t.Fatalf("round trip mismatch for %s: got %q want %q", k, decoded[k], v)
		}
	}
}

func indexByte(s string, b byte, from int) int {
	for i := from; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}
