package rocketmq

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net"
	"strconv"
)

// DecodeMessageID parses an offsetMsgId as built by
// MessageDecoder.createMessageId (rocketmq-all-4.9.7): uppercase hex of
// storeHostIP | port (BE uint32) | commitLogOffset (BE uint64). The host
// part is 4 bytes for IPv4 and 16 bytes for IPv6, so the full id is
// respectively 32 or 56 hex characters.
func DecodeMessageID(msgID string) (host string, port int, physicalOffset int64, err error) {
	raw, derr := hex.DecodeString(msgID)
	if derr != nil {
		return "", 0, 0, fmt.Errorf("MsgID 不是合法的十六进制: %w", derr)
	}
	var ipLen int
	switch len(raw) {
	case 4 + 4 + 8:
		ipLen = 4
	case 16 + 4 + 8:
		ipLen = 16
	default:
		return "", 0, 0, fmt.Errorf("MsgID 长度 %d 字节不符合 IPv4(16)/IPv6(28) 布局", len(raw))
	}
	ip := net.IP(raw[:ipLen])
	port = int(binary.BigEndian.Uint32(raw[ipLen : ipLen+4]))
	physicalOffset = int64(binary.BigEndian.Uint64(raw[ipLen+4:]))
	return net.JoinHostPort(ip.String(), strconv.Itoa(port)), port, physicalOffset, nil
}

// ViewMessageByID reads one message directly from the broker CommitLog via
// VIEW_MESSAGE_BY_ID (code 33). The address normally comes from
// DecodeMessageID; the response body is one standard CommitLog record, the
// same binary layout PULL_MESSAGE returns.
func (a *Admin) ViewMessageByID(addr string, physicalOffset int64) (*StoredMessage, error) {
	cmd, err := a.client.Invoke(addr, codeViewMessageById, map[string]string{
		"offset": strconv.FormatInt(physicalOffset, 10),
	}, nil)
	if err != nil {
		return nil, err
	}
	if err := cmd.CheckResponse(); err != nil {
		return nil, err
	}
	msgs, err := DecodeMessageBatch(cmd.Body)
	if err != nil {
		return nil, fmt.Errorf("decode viewed message: %w", err)
	}
	if len(msgs) == 0 {
		return nil, fmt.Errorf("broker returned an empty message body")
	}
	return msgs[0], nil
}

// QueryMessages looks messages up through the broker IndexFile using
// QUERY_MESSAGE (code 12). The index is keyed by the KEYS message property,
// scoped to one topic and a [begin, end] store-time window (epoch millis).
// QUERY_NOT_FOUND (22) is a normal empty result, not an error.
func (a *Admin) QueryMessages(addr, topic, key string, maxNum int, begin, end int64) ([]*StoredMessage, error) {
	if topic == "" || key == "" {
		return nil, fmt.Errorf("topic and key are required")
	}
	if maxNum <= 0 {
		maxNum = 16
	}
	cmd, err := a.client.Invoke(addr, codeQueryMessage, map[string]string{
		"topic":          topic,
		"key":            key,
		"maxNum":         strconv.Itoa(maxNum),
		"beginTimestamp": strconv.FormatInt(begin, 10),
		"endTimestamp":   strconv.FormatInt(end, 10),
	}, nil)
	if err != nil {
		return nil, err
	}
	if cmd.Code == responseQueryNotFound {
		return []*StoredMessage{}, nil
	}
	if err := cmd.CheckResponse(); err != nil {
		return nil, err
	}
	if len(cmd.Body) == 0 {
		return []*StoredMessage{}, nil
	}
	msgs, err := DecodeMessageBatch(cmd.Body)
	if err != nil {
		return nil, fmt.Errorf("decode queried messages: %w", err)
	}
	return msgs, nil
}
