// Package service contains the dashboard's application layer: it turns
// raw RocketMQ Remoting responses into the JSON views consumed by the
// frontend. The only data backend is the live RocketMQ cluster.
package service

import (
	"context"
	"strings"
	"time"
)

// Snapshot is the full cluster view pushed to the dashboard and over SSE.
type Snapshot struct {
	Mode        string        `json:"mode"`
	GeneratedAt time.Time     `json:"generatedAt"`
	NameServers []string      `json:"nameServers"`
	Clusters    []ClusterView `json:"clusters"`
	Brokers     []BrokerView  `json:"brokers"`
	Topics      []TopicView   `json:"topics"`
	Groups      []GroupView   `json:"groups"`
	Stats       StatsView     `json:"stats"`
	// Error holds the last collection error in live mode; the dashboard
	// keeps serving the previous data while surfacing the problem.
	Error string `json:"error,omitempty"`
}

// ClusterView groups broker names under a RocketMQ cluster.
type ClusterView struct {
	Name        string   `json:"name"`
	BrokerNames []string `json:"brokerNames"`
}

// BrokerView is one broker node plus the runtime fields the UI shows.
type BrokerView struct {
	Name     string `json:"name"`
	Cluster  string `json:"cluster"`
	Address  string `json:"address"`
	BrokerID string `json:"brokerId"`
	Master   bool   `json:"master"`
	Version  string `json:"version"`
	PutTps   string `json:"putTps"`
	// GetTps is the 1-minute average pull (consume) TPS in messages/s,
	// sourced from the broker runtime field getTotalTps.
	GetTps  string            `json:"getTps"`
	Status  string            `json:"status"`
	Runtime map[string]string `json:"runtime,omitempty"`
}

// TopicView is one topic. Queue details are loaded on demand to keep
// snapshots lightweight.
type TopicView struct {
	Name        string   `json:"name"`
	System      bool     `json:"system"`
	BrokerNames []string `json:"brokerNames,omitempty"`
}

// GroupView is one subscription group aggregated from broker configs.
type GroupView struct {
	Name          string `json:"name"`
	ConsumeEnable bool   `json:"consumeEnable"`
	RetryMaxTimes int    `json:"retryMaxTimes"`
	Broker        string `json:"broker"`
}

// StatsView carries the headline counters.
type StatsView struct {
	ClusterCount int `json:"clusterCount"`
	BrokerCount  int `json:"brokerCount"`
	MasterCount  int `json:"masterCount"`
	TopicCount   int `json:"topicCount"`
	GroupCount   int `json:"groupCount"`
}

// QueueProgress is the offset detail of one message queue.
type QueueProgress struct {
	Topic          string `json:"topic"`
	BrokerName     string `json:"brokerName"`
	QueueID        int    `json:"queueId"`
	BrokerAddr     string `json:"brokerAddr"`
	MinOffset      int64  `json:"minOffset"`
	MaxOffset      int64  `json:"maxOffset"`
	ConsumerOffset int64  `json:"consumerOffset"`
	Diff           int64  `json:"diff"`
}

// GroupProgress is the detailed consume progress of one consumer group.
type GroupProgress struct {
	Group        string          `json:"group"`
	Online       bool            `json:"online"`
	ClientCount  int             `json:"clientCount"`
	ConsumeType  string          `json:"consumeType"`
	MessageModel string          `json:"messageModel"`
	Queues       []QueueProgress `json:"queues"`
	TotalDiff    int64           `json:"totalDiff"`
}

// TopicRouteView is the detailed routing of one topic.
type TopicRouteView struct {
	Topic  string       `json:"topic"`
	Queues []QueueRoute `json:"queues"`
}

// QueueRoute describes one broker's queue allocation for a topic.
type QueueRoute struct {
	BrokerName     string `json:"brokerName"`
	ReadQueueNums  int    `json:"readQueueNums"`
	WriteQueueNums int    `json:"writeQueueNums"`
	Perm           int    `json:"perm"`
}

// CreateTopicRequest is the body of POST /api/topics.
type CreateTopicRequest struct {
	Topic      string `json:"topic"`
	QueueNums  int    `json:"queueNums"`
	BrokerName string `json:"brokerName"`
}

// SendMessageRequest is the body of POST /api/messages/send. Tag and Keys
// are optional; Body is the raw message payload encoded as UTF-8 text.
type SendMessageRequest struct {
	Topic string `json:"topic"`
	Tag   string `json:"tag"`
	Keys  string `json:"keys"`
	Body  string `json:"body"`
}

// SendMessageView reports where a published message landed.
type SendMessageView struct {
	MsgID       string `json:"msgId"`
	Topic       string `json:"topic"`
	BrokerName  string `json:"brokerName"`
	BrokerAddr  string `json:"brokerAddr"`
	QueueID     int    `json:"queueId"`
	QueueOffset int64  `json:"queueOffset"`
}

// QueryMessageByKeyRequest drives an IndexFile lookup (QUERY_MESSAGE).
type QueryMessageByKeyRequest struct {
	Topic  string
	Key    string
	Begin  int64 // epoch millis, inclusive
	End    int64 // epoch millis, inclusive
	MaxNum int
}

// MessageTraceEvent is one decoded record from RMQ_SYS_TRACE_TOPIC.
// RocketMQ 4.9.7 trace records (TraceDataEncoder) identify the consumer
// group and timestamps but not the individual client host; online client
// addresses remain available through the consumer connection list.
type MessageTraceEvent struct {
	TraceType   string `json:"traceType"` // Pub | SubBefore | SubAfter
	Timestamp   int64  `json:"timestamp"`
	GroupName   string `json:"groupName"`
	MsgID       string `json:"msgId"`       // client uniq id
	OffsetMsgID string `json:"offsetMsgId"` // broker offsetMsgId
	Keys        string `json:"keys"`
	Topic       string `json:"topic,omitempty"`
	StoreHost   string `json:"storeHost,omitempty"`
	BodyLength  int    `json:"bodyLength,omitempty"`
	RetryTimes  int    `json:"retryTimes,omitempty"`
	CostTime    int64  `json:"costTime,omitempty"`
	Success     *bool  `json:"success,omitempty"`
	ContextCode int    `json:"contextCode,omitempty"`
}

// Consume status values reported per browsed message.
const (
	// ConsumeStatusConsumed means the group's committed offset is past the
	// message's queue offset.
	ConsumeStatusConsumed = "consumed"
	// ConsumeStatusPending means the message is still waiting to be consumed.
	ConsumeStatusPending = "pending"
	// ConsumeStatusUnknown means no group was selected or no offset exists.
	ConsumeStatusUnknown = "unknown"
)

// MessageQuery selects a page of messages to browse. QueueID < 0 means
// every queue of the topic; Position is "latest" (default) or "earliest".
type MessageQuery struct {
	Topic    string
	Group    string
	QueueID  int
	Position string
	Limit    int
}

// MessageView is one stored message rendered for the dashboard.
type MessageView struct {
	MsgID          string            `json:"msgId"`
	Topic          string            `json:"topic"`
	QueueID        int               `json:"queueId"`
	QueueOffset    int64             `json:"queueOffset"`
	BornTime       int64             `json:"bornTime"`
	StoreTime      int64             `json:"storeTime"`
	BornHost       string            `json:"bornHost"`
	StoreHost      string            `json:"storeHost"`
	Tag            string            `json:"tag"`
	Keys           string            `json:"keys"`
	ReconsumeTimes int               `json:"reconsumeTimes"`
	BodyLength     int               `json:"bodyLength"`
	Body           string            `json:"body"`
	Properties     map[string]string `json:"properties"`
	ConsumeStatus  string            `json:"consumeStatus"`
}

// MessagePage is the answer of GET /api/messages.
type MessagePage struct {
	Topic     string        `json:"topic"`
	Group     string        `json:"group"`
	Position  string        `json:"position"`
	Messages  []MessageView `json:"messages"`
	MinOffset int64         `json:"minOffset"`
	MaxOffset int64         `json:"maxOffset"`
	Note      string        `json:"note,omitempty"`
}

// Service is the live RocketMQ backend contract. Every method is
// context-aware for timeout control.
type Service interface {
	Mode() string
	Snapshot(ctx context.Context) (*Snapshot, error)
	TopicRoute(ctx context.Context, topic string) (*TopicRouteView, error)
	CreateTopic(ctx context.Context, req CreateTopicRequest) error
	DeleteTopic(ctx context.Context, topic, cluster string) error
	GroupProgress(ctx context.Context, group string) (*GroupProgress, error)
	Messages(ctx context.Context, q MessageQuery) (*MessagePage, error)
	SendMessage(ctx context.Context, req SendMessageRequest) (*SendMessageView, error)
	QueryMessageByID(ctx context.Context, msgID string) (*MessageView, error)
	QueryMessageByKey(ctx context.Context, req QueryMessageByKeyRequest) (*MessagePage, error)
	QueryMessageTrace(ctx context.Context, msgID, uniqID string) ([]MessageTraceEvent, error)
}

// systemTopicPrefixes and systemTopicNames mirror MixAll.isSystemTopic in
// RocketMQ, used to visually separate internal topics and to block manual
// sends into topics the broker handles with special semantics.
const (
	systemTopicPrefix     = "rmq_sys_"
	retryGroupTopicPrefix = "%RETRY%"
	dlqGroupTopicPrefix   = "%DLQ%"
)

var systemTopicNames = map[string]struct{}{
	"TBW102":                      {},
	"BenchmarkTest":               {},
	"OFFSET_MOVED_EVENT":          {},
	"SCHEDULE_TOPIC_XXXX":         {},
	"RMQ_SYS_TRANS_HALF_TOPIC":    {},
	"RMQ_SYS_TRANS_OP_HALF_TOPIC": {},
	"SELF_TEST_TOPIC":             {},
	"DefaultCluster":              {},
	"RMQ_SYS_TRACE_TOPIC":         {},
}

func isSystemTopic(topic string) bool {
	if strings.HasPrefix(topic, systemTopicPrefix) ||
		strings.HasPrefix(topic, retryGroupTopicPrefix) ||
		strings.HasPrefix(topic, dlqGroupTopicPrefix) {
		return true
	}
	_, ok := systemTopicNames[topic]
	return ok
}
