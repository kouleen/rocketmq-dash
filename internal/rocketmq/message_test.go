package rocketmq

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"net"
	"testing"
)

// buildRecord serializes one CommitLog record using the exact field order
// of MessageDecoder.decode (rocketmq-all-4.9.7), prefixed with TOTALSIZE.
func buildRecord(t *testing.T, sysFlag uint32, queueID uint32, queueOffset, physicOffset,
	bornTime, storeTime int64, bornIP, storeIP net.IP, bornPort, storePort uint32,
	body []byte, topic string, props string) []byte {
	t.Helper()
	var rec bytes.Buffer
	putU32 := func(v uint32) { _ = binary.Write(&rec, binary.BigEndian, v) }
	putU64 := func(v int64) { _ = binary.Write(&rec, binary.BigEndian, uint64(v)) }
	putU16 := func(v uint16) { _ = binary.Write(&rec, binary.BigEndian, v) }

	putU32(messageMagicCode)
	putU32(12345) // bodyCRC
	putU32(queueID)
	putU32(0) // flag
	putU64(queueOffset)
	putU64(physicOffset)
	putU32(sysFlag)
	putU64(bornTime)
	rec.Write(bornIP)
	putU32(bornPort)
	putU64(storeTime)
	rec.Write(storeIP)
	putU32(storePort)
	putU32(0) // reconsumeTimes
	putU64(0) // preparedTransactionOffset
	putU32(uint32(len(body)))
	rec.Write(body)
	rec.WriteByte(byte(len(topic)))
	rec.WriteString(topic)
	putU16(uint16(len(props)))
	rec.WriteString(props)

	frame := make([]byte, 4+rec.Len())
	binary.BigEndian.PutUint32(frame, uint32(4+rec.Len()))
	copy(frame[4:], rec.Bytes())
	return frame
}

func zlibCompress(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := zlib.NewWriter(&buf)
	if _, err := w.Write(raw); err != nil {
		t.Fatalf("zlib write: %v", err)
	}
	_ = w.Close()
	return buf.Bytes()
}

func TestDecodeStoredMessageIPv4(t *testing.T) {
	body := []byte(`{"orderId":"A-1","amount":261}`)
	props := "TAGS" + "\x01" + "Create" + "\x02" + "KEYS" + "\x01" + "KEY-A-1"
	frame := buildRecord(t, 0, 2, 107, 8888, 1_700_000_000_000, 1_700_000_000_100,
		net.ParseIP("192.168.1.5").To4(), net.ParseIP("10.0.0.1").To4(),
		52831, 10911, body, "ORDER_TOPIC", props)

	msgs, err := DecodeMessageBatch(frame)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("want 1 message, got %d", len(msgs))
	}
	m := msgs[0]
	if m.QueueID != 2 || m.QueueOffset != 107 || m.CommitLogOffset != 8888 {
		t.Fatalf("unexpected queue fields: %+v", m)
	}
	if m.Topic != "ORDER_TOPIC" || string(m.Body) != string(body) {
		t.Fatalf("topic/body mismatch: topic=%s body=%s", m.Topic, m.Body)
	}
	if m.Properties["TAGS"] != "Create" || m.Properties["KEYS"] != "KEY-A-1" {
		t.Fatalf("properties mismatch: %+v", m.Properties)
	}
	if m.BornHost != "192.168.1.5:52831" || m.StoreHost != "10.0.0.1:10911" {
		t.Fatalf("host mismatch: born=%s store=%s", m.BornHost, m.StoreHost)
	}
	// offsetMsgId = uppercase hex(storeIP | port | commitLogOffset).
	wantMsgID := "0A000001" + "00002A9F" + "00000000000022B8"
	if m.MsgID != wantMsgID {
		t.Fatalf("msgId mismatch:\n want %s\n got  %s", wantMsgID, m.MsgID)
	}
}

func TestDecodeStoredMessageIPv6Zlib(t *testing.T) {
	rawBody := []byte(`{"event":"compressed-payload","v":1}`)
	body := zlibCompress(t, rawBody)
	sysFlag := uint32(sysFlagCompressed | sysFlagBornHostV6 | sysFlagStoreHostV6)
	frame := buildRecord(t, sysFlag, 0, 5, 99, 1_700_000_001_000, 1_700_000_001_100,
		net.ParseIP("2001:db8::1").To16(), net.ParseIP("2001:db8::2").To16(),
		40001, 10911, body, "IP6_TOPIC", "TAGS\x01Ping")

	msgs, err := DecodeMessageBatch(frame)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	m := msgs[0]
	if m.SysFlag&int32(sysFlagBornHostV6) == 0 {
		t.Fatal("v6 flag lost")
	}
	if m.BornHost != "[2001:db8::1]:40001" {
		t.Fatalf("born host mismatch: %s", m.BornHost)
	}
	if m.StoreHost != "[2001:db8::2]:10911" {
		t.Fatalf("store host mismatch: %s", m.StoreHost)
	}
	if string(m.Body) != string(rawBody) {
		t.Fatalf("zlib body mismatch: %s", m.Body)
	}
	if m.BodyDecompressFailed {
		t.Fatal("decompress should succeed for zlib")
	}
}

func TestDecodeMessageBatchTwoRecords(t *testing.T) {
	body := []byte("ok")
	first := buildRecord(t, 0, 0, 10, 100, 1, 2,
		net.ParseIP("127.0.0.1").To4(), net.ParseIP("127.0.0.1").To4(),
		1, 10911, body, "T", "")
	second := buildRecord(t, 0, 1, 11, 200, 3, 4,
		net.ParseIP("127.0.0.1").To4(), net.ParseIP("127.0.0.1").To4(),
		1, 10911, body, "T", "")
	msgs, err := DecodeMessageBatch(append(first, second...))
	if err != nil {
		t.Fatalf("decode batch: %v", err)
	}
	if len(msgs) != 2 || msgs[0].CommitLogOffset != 100 || msgs[1].CommitLogOffset != 200 {
		t.Fatalf("batch mismatch: %+v", msgs)
	}
}

func TestDecodeBadMagic(t *testing.T) {
	bad := make([]byte, 32)
	binary.BigEndian.PutUint32(bad[0:], 32)
	binary.BigEndian.PutUint32(bad[4:], 0xDEADBEEF)
	if _, err := DecodeMessageBatch(bad); err == nil {
		t.Fatal("expected magic code error, got nil")
	}
}
