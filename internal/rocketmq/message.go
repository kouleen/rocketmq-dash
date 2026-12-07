package rocketmq

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strconv"
)

// Stored-message wire constants, verified against
// org.apache.rocketmq.common.message.MessageDecoder / MessageSysFlag
// (rocketmq-all-4.9.7).
const (
	// messageMagicCode is MESSAGE_MAGIC_CODE = 0xDAA320A7.
	messageMagicCode uint32 = 0xDAA320A7

	sysFlagCompressed      = 0x1      // MessageSysFlag.COMPRESSED_FLAG
	sysFlagBornHostV6      = 0x1 << 4 // BORNHOST_V6_FLAG
	sysFlagStoreHostV6     = 0x1 << 5 // STOREHOSTADDRESS_V6_FLAG
	sysFlagCompressionMask = 0x7 << 8 // COMPRESSION_TYPE_COMPARATOR
	compressionZlibType    = 0x3 << 8 // COMPRESSION_ZLIB_TYPE

	propNameValueSep = 0x01 // MessageDecoder.NAME_VALUE_SEPARATOR
	propPairSep      = 0x02 // MessageDecoder.PROPERTY_SEPARATOR
)

// StoredMessage mirrors the decoded fields of one MessageExt record as
// stored in the CommitLog (MessageDecoder.decode, rocketmq-all-4.9.7).
type StoredMessage struct {
	StoreSize       int32
	QueueID         int32
	Flag            int32
	QueueOffset     int64
	CommitLogOffset int64
	SysFlag         int32
	BornTimestamp   int64
	BornHost        string
	StoreTimestamp  int64
	StoreHost       string
	ReconsumeTimes  int32
	Topic           string
	Body            []byte
	Properties      map[string]string
	// MsgID is the offsetMsgId: hex(storeHostIP + port + commitLogOffset).
	MsgID string
	// BodyDecompressFailed is set when the body uses a compression type the
	// standard library cannot expand; Body then holds the raw bytes.
	BodyDecompressFailed bool
}

// DecodeMessageBatch parses the body of a PULL_MESSAGE response. The body is
// a concatenation of full CommitLog records, each prefixed by its own
// 4-byte total size (see PullMessageProcessor.readGetMessageResult).
func DecodeMessageBatch(buf []byte) ([]*StoredMessage, error) {
	var out []*StoredMessage
	pos := 0
	for pos < len(buf) {
		if len(buf)-pos < 4 {
			return nil, fmt.Errorf("truncated message frame at offset %d", pos)
		}
		total := int(binary.BigEndian.Uint32(buf[pos:]))
		if total < 4 || pos+total > len(buf) {
			return nil, fmt.Errorf("invalid message store size %d at offset %d", total, pos)
		}
		// Each buffer keeps its TOTALSIZE prefix, matching MessageDecoder
		// (clientDecode reads storeSize as the first int).
		msg, err := decodeStoredMessage(buf[pos : pos+total])
		if err != nil {
			return nil, err
		}
		out = append(out, msg)
		pos += total
	}
	return out, nil
}

// decodeStoredMessage walks the fixed-size header in the exact order of
// MessageDecoder.decode (the record starts right after its TOTALSIZE prefix).
func decodeStoredMessage(r []byte) (*StoredMessage, error) {
	c := &cursor{buf: r}
	m := &StoredMessage{Properties: map[string]string{}}

	m.StoreSize = int32(c.uint32()) // magic position overlaps the first slot
	magic := c.uint32()
	if magic != messageMagicCode {
		return nil, fmt.Errorf("unexpected message magic code 0x%X", magic)
	}
	_ = c.uint32() // bodyCRC
	m.QueueID = int32(c.uint32())
	m.Flag = int32(c.uint32())
	m.QueueOffset = c.int64()
	m.CommitLogOffset = c.int64()
	m.SysFlag = int32(c.uint32())
	m.BornTimestamp = c.int64()
	m.BornHost = c.host(m.SysFlag&sysFlagBornHostV6 != 0)
	m.StoreTimestamp = c.int64()
	storeIP, storePort, storeHost := c.hostWithBytes(m.SysFlag&sysFlagStoreHostV6 != 0)
	m.StoreHost = storeHost
	m.ReconsumeTimes = int32(c.uint32())
	_ = c.int64() // preparedTransactionOffset

	bodyLen := int(c.uint32())
	rawBody, err := c.bytes(bodyLen)
	if err != nil {
		return nil, err
	}
	m.Body = rawBody
	if m.SysFlag&sysFlagCompressed != 0 {
		switch m.SysFlag & sysFlagCompressionMask {
		case compressionZlibType, 0:
			if expanded, derr := zlibExpand(rawBody); derr == nil {
				m.Body = expanded
			} else {
				m.BodyDecompressFailed = true
			}
		default:
			// LZ4/ZSTD need third-party codecs; keep the raw payload.
			m.BodyDecompressFailed = true
		}
	}

	topicLen, err := c.byteValue()
	if err != nil {
		return nil, err
	}
	topicBytes, err := c.bytes(int(topicLen))
	if err != nil {
		return nil, err
	}
	m.Topic = string(topicBytes)

	propsLen := c.int16()
	if propsLen > 0 {
		propsBytes, err := c.bytes(int(propsLen))
		if err != nil {
			return nil, err
		}
		m.Properties = parseProperties(propsBytes)
	}

	// offsetMsgId = hex(storeHostIP | port BE int32 | commitLogOffset BE int64),
	// matching MessageDecoder.createMessageId (uppercase hex, no separators).
	id := make([]byte, 0, len(storeIP)+4+8)
	id = append(id, storeIP...)
	id = binary.BigEndian.AppendUint32(id, storePort)
	id = binary.BigEndian.AppendUint64(id, uint64(m.CommitLogOffset))
	m.MsgID = encodeHexUpper(id)
	return m, nil
}

// cursor is a bounds-checked big-endian reader over one message record.
type cursor struct {
	buf []byte
	pos int
}

func (c *cursor) uint32() uint32 {
	v := binary.BigEndian.Uint32(c.buf[c.pos:])
	c.pos += 4
	return v
}

func (c *cursor) int64() int64 {
	v := binary.BigEndian.Uint64(c.buf[c.pos:])
	c.pos += 8
	return int64(v)
}

func (c *cursor) int16() int16 {
	v := binary.BigEndian.Uint16(c.buf[c.pos:])
	c.pos += 2
	return int16(v)
}

func (c *cursor) byteValue() (byte, error) {
	if c.pos+1 > len(c.buf) {
		return 0, io.ErrUnexpectedEOF
	}
	v := c.buf[c.pos]
	c.pos++
	return v, nil
}

func (c *cursor) bytes(n int) ([]byte, error) {
	if n < 0 || c.pos+n > len(c.buf) {
		return nil, io.ErrUnexpectedEOF
	}
	out := make([]byte, n)
	copy(out, c.buf[c.pos:c.pos+n])
	c.pos += n
	return out, nil
}

// host reads an IPv4/IPv6 address followed by a big-endian int32 port and
// renders the conventional "ip:port" / "[ip6]:port" notation.
func (c *cursor) host(v6 bool) string {
	_, _, s := c.hostWithBytes(v6)
	return s
}

func (c *cursor) hostWithBytes(v6 bool) (ip []byte, port uint32, rendered string) {
	ipLen := 4
	if v6 {
		ipLen = 16
	}
	ip = append([]byte(nil), c.buf[c.pos:c.pos+ipLen]...)
	c.pos += ipLen
	port = c.uint32()
	if v6 {
		rendered = "[" + net.IP(ip).String() + "]:" + strconv.FormatUint(uint64(port), 10)
	} else {
		rendered = net.IP(ip).String() + ":" + strconv.FormatUint(uint64(port), 10)
	}
	return ip, port, rendered
}

// parseProperties splits the RocketMQ property block: pairs are separated by
// 0x02 and each key/value by 0x01.
func parseProperties(b []byte) map[string]string {
	out := make(map[string]string)
	for _, pair := range bytes.Split(b, []byte{propPairSep}) {
		if len(pair) == 0 {
			continue
		}
		key, value, ok := bytes.Cut(pair, []byte{propNameValueSep})
		if !ok {
			continue
		}
		out[string(key)] = string(value)
	}
	return out
}

func zlibExpand(src []byte) ([]byte, error) {
	r, err := zlib.NewReader(bytes.NewReader(src))
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(r)
}

func encodeHexUpper(b []byte) string {
	const hexChars = "0123456789ABCDEF"
	out := make([]byte, len(b)*2)
	for i, v := range b {
		out[i*2] = hexChars[v>>4]
		out[i*2+1] = hexChars[v&0x0F]
	}
	return string(out)
}
