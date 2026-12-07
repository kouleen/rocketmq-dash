package rocketmq

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// dashboardProducerGroup labels messages published from the dashboard.
// Brokers do not require producer groups to be registered beforehand (only
// consumer subscription groups do), so a fixed identity is sufficient.
const dashboardProducerGroup = "DASHBOARD_PRODUCER"

// maxMessageBody mirrors the broker default messageStore.maxMessageSize
// (4 MiB); requests beyond it are rejected client-side with a clear error.
const maxMessageBody = 4 * 1024 * 1024

// SendResult is the parsed outcome of SEND_MESSAGE_V2 (code 310).
type SendResult struct {
	MsgID       string
	QueueID     int
	QueueOffset int64
}

// encodeProperties serializes message properties exactly like
// MessageDecoder.messageProperties2String in rocketmq-all-4.9.7:
// key1<SOH>value1<STX>key2<SOH>value2, where SOH=0x01 and STX=0x02.
// Keys are sorted so the wire payload stays deterministic.
func encodeProperties(props map[string]string) string {
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"\x01"+props[k])
	}
	return strings.Join(parts, "\x02")
}

// SendMessage publishes one message to one broker queue using
// SEND_MESSAGE_V2 (code 310). The compact ext-field names (a..n) mirror
// SendMessageRequestHeaderV2, which the official client sends whenever
// sendSmartMsg is enabled. The raw body is carried as the command body;
// TAGS/KEYS and any custom attributes travel inside the properties string.
func (a *Admin) SendMessage(addr, brokerName, topic string, queueID int, properties map[string]string, body []byte) (*SendResult, error) {
	if len(body) == 0 {
		return nil, fmt.Errorf("message body is empty")
	}
	if len(body) > maxMessageBody {
		return nil, fmt.Errorf("message body %d bytes exceeds the 4 MiB broker limit", len(body))
	}
	ext := map[string]string{
		"a": dashboardProducerGroup,                        // producerGroup
		"b": topic,                                         // topic
		"c": defaultSystemTopic,                            // defaultTopic (TBW102)
		"d": "4",                                           // defaultTopicQueueNums
		"e": strconv.Itoa(queueID),                         // queueId
		"f": "0",                                           // sysFlag: uncompressed, single tag, non-transactional
		"g": strconv.FormatInt(time.Now().UnixMilli(), 10), // bornTimestamp
		"h": "0",                                           // flag (user message flag)
		"i": encodeProperties(properties),
		"j": "0",     // reconsumeTimes
		"k": "false", // unitMode
		"m": "false", // batch
		"n": brokerName,
	}
	cmd, err := a.client.Invoke(addr, codeSendMessageV2, ext, body)
	if err != nil {
		return nil, err
	}
	if err := cmd.CheckResponse(); err != nil {
		return nil, err
	}
	res := &SendResult{
		MsgID:       cmd.ExtFields["msgId"],
		QueueOffset: parseExtOffset(cmd.ExtFields, "queueOffset"),
	}
	if raw, ok := cmd.ExtFields["queueId"]; ok {
		if n, perr := strconv.Atoi(raw); perr == nil {
			res.QueueID = n
		}
	}
	if res.MsgID == "" {
		return nil, fmt.Errorf("broker accepted the message but returned no msgId")
	}
	return res, nil
}
