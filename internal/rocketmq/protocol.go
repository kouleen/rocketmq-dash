// Package rocketmq implements a minimal Apache RocketMQ Remoting client
// (the JSON-serialized TCP protocol used by NameServer and Broker) using
// only the Go standard library.
//
// Wire frame (big-endian), verified against apache/rocketmq 4.9.7:
//
//	+---------------------------+------------------------------------------+
//	| total length   (4 bytes)  | 4 + header length + body length          |
//	+---------------------------+------------------------------------------+
//	| header length  (4 bytes)  | high byte = SerializeType (0 = JSON),    |
//	|                           | low 3 bytes = JSON header byte length    |
//	+---------------------------+------------------------------------------+
//	| header JSON               | RemotingCommand fields                   |
//	+---------------------------+------------------------------------------+
//	| body (optional)           | opaque payload, often JSON               |
//	+---------------------------+------------------------------------------+
package rocketmq

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

// RocketMQ Remoting request codes, copied verbatim from
// org.apache.rocketmq.common.protocol.RequestCode (rocketmq-all-4.9.7).
const (
	codePullMessage                   = 11  // PULL_MESSAGE (Broker)
	codeQueryMessage                  = 12  // QUERY_MESSAGE (Broker, IndexFile lookup by key)
	codeQueryConsumerOffset           = 14  // QUERY_CONSUMER_OFFSET
	codeUpdateAndCreateTopic          = 17  // UPDATE_AND_CREATE_TOPIC
	codeViewMessageById               = 33  // VIEW_MESSAGE_BY_ID (Broker, direct CommitLog read)
	codeSendMessageV2                 = 310 // SEND_MESSAGE_V2 (Broker)
	codeGetBrokerRuntimeInfo          = 28  // GET_BROKER_RUNTIME_INFO
	codeSearchOffsetByTimestamp       = 29  // SEARCH_OFFSET_BY_TIMESTAMP
	codeGetMaxOffset                  = 30  // GET_MAX_OFFSET
	codeGetMinOffset                  = 31  // GET_MIN_OFFSET
	codeGetConsumerListByGroup        = 38  // GET_CONSUMER_LIST_BY_GROUP
	codeGetRouteinfoByTopic           = 105 // GET_ROUTEINFO_BY_TOPIC (NameServer)
	codeGetBrokerClusterInfo          = 106 // GET_BROKER_CLUSTER_INFO (NameServer)
	codeGetAllSubscriptionGroupConf   = 201 // GET_ALL_SUBSCRIPTIONGROUP_CONFIG (Broker)
	codeGetConsumerConnectionList     = 203 // GET_CONSUMER_CONNECTION_LIST (Broker)
	codeGetAllTopicListFromNameserver = 206 // GET_ALL_TOPIC_LIST_FROM_NAMESERVER
	codeDeleteTopicInNamesrv          = 216 // DELETE_TOPIC_IN_NAMESRV (NameServer)
)

// ResponseCode values in org.apache.rocketmq.common.protocol.ResponseCode.
const (
	responseSuccess              = 0
	ResponsePullNotFound         = 19 // PULL_NOT_FOUND: no message at the requested offset
	ResponsePullRetryImmediately = 20 // PULL_RETRY_IMMEDIATELY
	ResponsePullOffsetMoved      = 21 // PULL_OFFSET_MOVED: use extFields.nextBeginOffset
	responseQueryNotFound        = 22 // QUERY_NOT_FOUND: key not present in the IndexFile window
)

// rpcTypeResponse is bit 0 of flag; kept for documentation, responses are
// primarily identified by their response code.
const rpcTypeResponse = 1

// maxFrameSize caps a single Remoting frame to 64 MiB to guard against
// malformed length headers.
const maxFrameSize = 64 * 1024 * 1024

// sdkVersion is sent in every header; NameServer/Broker do not enforce it.
const sdkVersion = 443

// Command mirrors org.apache.rocketmq.remoting.protocol.RemotingCommand.
type Command struct {
	Code      int               `json:"code"`
	Language  string            `json:"language"`
	Version   int               `json:"version"`
	Opaque    int32             `json:"opaque"`
	Flag      int               `json:"flag"`
	Remark    string            `json:"remark,omitempty"`
	ExtFields map[string]string `json:"extFields,omitempty"`
	Body      []byte            `json:"-"`
}

// newRequest builds a request command with the JSON serialization defaults
// used by the official Java client.
func newRequest(opaque int32, code int, extFields map[string]string, body []byte) *Command {
	return &Command{
		Code:      code,
		Language:  "JAVA",
		Version:   sdkVersion,
		Opaque:    opaque,
		Flag:      0,
		ExtFields: extFields,
		Body:      body,
	}
}

// Encode serializes the command into a single Remoting frame.
func (c *Command) Encode() ([]byte, error) {
	header, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("marshal remoting header: %w", err)
	}
	if len(header) > 0xFFFFFF {
		return nil, errors.New("remoting header exceeds 16 MiB")
	}
	total := 4 + len(header) + len(c.Body)
	frame := make([]byte, 8+len(header)+len(c.Body))
	binary.BigEndian.PutUint32(frame[0:4], uint32(total))
	// SerializeType.JSON has code 0, so the high byte stays zero.
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(header)))
	copy(frame[8:], header)
	copy(frame[8+len(header):], c.Body)
	return frame, nil
}

// DecodeFrame reads exactly one Remoting frame from r.
func DecodeFrame(r io.Reader) (*Command, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, fmt.Errorf("read frame length: %w", err)
	}
	total := binary.BigEndian.Uint32(lenBuf[:])
	if total < 4 || int(total) > maxFrameSize {
		return nil, fmt.Errorf("invalid frame length %d", total)
	}
	payload := make([]byte, total)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, fmt.Errorf("read frame payload: %w", err)
	}
	markedHeaderLen := binary.BigEndian.Uint32(payload[0:4])
	headerLen := int(markedHeaderLen & 0x00FFFFFF)
	if headerLen <= 0 || headerLen > int(total)-4 {
		return nil, fmt.Errorf("invalid header length %d", headerLen)
	}
	cmd := &Command{}
	if err := json.Unmarshal(payload[4:4+headerLen], cmd); err != nil {
		return nil, fmt.Errorf("unmarshal remoting header: %w", err)
	}
	if bodyLen := int(total) - 4 - headerLen; bodyLen > 0 {
		cmd.Body = make([]byte, bodyLen)
		copy(cmd.Body, payload[4+headerLen:])
	}
	return cmd, nil
}

// repairBareObjectKeys makes RocketMQ's non-standard JSON digestible for
// Go's strict encoder. The Java server serializes Map<Long, ...> (e.g.
// BrokerData.brokerAddrs) with unquoted numeric keys such as
//
//	{"brokerAddrs":{0:"host:10911"}}
//
// because its Jackson mapper enables ALLOW_UNQUOTED_FIELD_NAMES. This
// scanner rewrites only bare numeric keys inside objects into quoted
// strings; string contents and numeric values are left untouched.
func repairBareObjectKeys(src []byte) []byte {
	var out bytes.Buffer
	out.Grow(len(src) + 8)
	inString := false
	escaped := false
	// objectStack marks container nesting: true = object, false = array.
	objectStack := make([]bool, 0, 8)

	lastSignificant := func() byte {
		raw := out.Bytes()
		for j := len(raw) - 1; j >= 0; j-- {
			switch raw[j] {
			case ' ', '\t', '\n', '\r':
				continue
			default:
				return raw[j]
			}
		}
		return 0
	}

	for i := 0; i < len(src); {
		b := src[i]
		if inString {
			out.WriteByte(b)
			switch {
			case escaped:
				escaped = false
			case b == '\\':
				escaped = true
			case b == '"':
				inString = false
			}
			i++
			continue
		}
		switch b {
		case '"':
			inString = true
			out.WriteByte(b)
			i++
		case '{':
			objectStack = append(objectStack, true)
			out.WriteByte(b)
			i++
		case '[':
			objectStack = append(objectStack, false)
			out.WriteByte(b)
			i++
		case '}', ']':
			if len(objectStack) > 0 {
				objectStack = objectStack[:len(objectStack)-1]
			}
			out.WriteByte(b)
			i++
		default:
			inObject := len(objectStack) > 0 && objectStack[len(objectStack)-1]
			if inObject && (b == '-' || b >= '0' && b <= '9') &&
				(lastSignificant() == '{' || lastSignificant() == ',') {
				// Bare numeric key: scan up to the colon and quote it.
				end := i
				for end < len(src) && src[end] != ':' {
					end++
				}
				key := strings.TrimSpace(string(src[i:end]))
				out.WriteByte('"')
				out.WriteString(key)
				out.WriteByte('"')
				i = end // the ':' is emitted by the normal path next iteration
			} else {
				out.WriteByte(b)
				i++
			}
		}
	}
	return out.Bytes()
}

// CheckResponse returns a descriptive error when the peer answers with a
// non-success code.
func (c *Command) CheckResponse() error {
	if c.Code != responseSuccess {
		if c.Remark != "" {
			return fmt.Errorf("rocketmq error: code=%d remark=%s", c.Code, c.Remark)
		}
		return fmt.Errorf("rocketmq error: code=%d", c.Code)
	}
	return nil
}
