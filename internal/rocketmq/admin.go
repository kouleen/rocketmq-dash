package rocketmq

import (
	"encoding/json"
	"fmt"
	"strconv"
)

// The structs below mirror the JSON body objects produced by the Java
// server, so field names must match the Java field names exactly.

// BrokerData mirrors org.apache.rocketmq.common.protocol.route.BrokerData.
// brokerAddrs keys are broker ids as strings ("0" is the master).
type BrokerData struct {
	Cluster     string            `json:"cluster"`
	BrokerName  string            `json:"brokerName"`
	BrokerAddrs map[string]string `json:"brokerAddrs"`
}

// QueueData mirrors the route QueueData for one topic.
type QueueData struct {
	BrokerName     string `json:"brokerName"`
	ReadQueueNums  int    `json:"readQueueNums"`
	WriteQueueNums int    `json:"writeQueueNums"`
	Perm           int    `json:"perm"`
	TopicSysFlag   int    `json:"topicSysFlag"`
}

// ClusterInfo mirrors org.apache.rocketmq.common.protocol.body.ClusterInfo.
type ClusterInfo struct {
	BrokerAddrTable  map[string]BrokerData `json:"brokerAddrTable"`
	ClusterAddrTable map[string][]string   `json:"clusterAddrTable"`
}

// TopicRouteData mirrors the body of GET_ROUTEINFO_BY_TOPIC.
type TopicRouteData struct {
	OrderTopicConf    string              `json:"orderTopicConf"`
	QueueDatas        []QueueData         `json:"queueDatas"`
	BrokerDatas       []BrokerData        `json:"brokerDatas"`
	FilterServerTable map[string][]string `json:"filterServerTable"`
}

// topicListBody mirrors org.apache.rocketmq.common.protocol.body.TopicList.
type topicListBody struct {
	TopicList  []string `json:"topicList"`
	BrokerAddr string   `json:"brokerAddr"`
}

// kvTable mirrors org.apache.rocketmq.common.protocol.body.KVTable, the
// body of GET_BROKER_RUNTIME_INFO.
type kvTable struct {
	Table map[string]string `json:"table"`
}

// SubscriptionGroupConfig mirrors the same-named Java class.
type SubscriptionGroupConfig struct {
	GroupName                      string `json:"groupName"`
	ConsumeEnable                  bool   `json:"consumeEnable"`
	ConsumeFromMinEnable           bool   `json:"consumeFromMinEnable"`
	ConsumeBroadcastEnable         bool   `json:"consumeBroadcastEnable"`
	RetryQueueNums                 int    `json:"retryQueueNums"`
	RetryMaxTimes                  int    `json:"retryMaxTimes"`
	BrokerID                       int64  `json:"brokerId"`
	WhichBrokerWhenConsumeSlowly   int64  `json:"whichBrokerWhenConsumeSlowly"`
	NotifyConsumerIDsChangedEnable bool   `json:"notifyConsumerIdsChangedEnable"`
}

// subscriptionGroupWrapper mirrors the body of GET_ALL_SUBSCRIPTIONGROUP_CONFIG.
type subscriptionGroupWrapper struct {
	SubscriptionGroupTable map[string]SubscriptionGroupConfig `json:"subscriptionGroupTable"`
}

// Connection mirrors org.apache.rocketmq.common.protocol.body.Connection.
type Connection struct {
	ClientID   string `json:"clientId"`
	ClientAddr string `json:"clientAddr"`
	Language   string `json:"language"`
	Version    int    `json:"version"`
}

// SubscriptionData mirrors the heartbeat SubscriptionData; only fields the
// dashboard displays are kept.
type SubscriptionData struct {
	Topic          string   `json:"topic"`
	SubString      string   `json:"subString"`
	TagsSet        []string `json:"tagsSet"`
	ExpressionType string   `json:"expressionType"`
	SubVersion     int64    `json:"subVersion"`
}

// ConsumerConnection mirrors the body of GET_CONSUMER_CONNECTION_LIST.
type ConsumerConnection struct {
	ConnectionSet     []Connection                `json:"connectionSet"`
	SubscriptionTable map[string]SubscriptionData `json:"subscriptionTable"`
	ConsumeType       string                      `json:"consumeType"`
	MessageModel      string                      `json:"messageModel"`
	ConsumeFromWhere  string                      `json:"consumeFromWhere"`
}

// defaultSystemTopic is the template topic used by the official dashboard
// when creating a new topic (requires autoCreateTopicEnable on the broker).
const defaultSystemTopic = "TBW102"

// permReadWrite is TopicConfig.PERM_READ | PERM_WRITE.
const permReadWrite = 6

// Admin wraps the Remoting client with dashboard-oriented operations.
type Admin struct {
	client      *Client
	nameServers []string
}

// NewAdmin builds an Admin bound to the given NameServer list.
func NewAdmin(client *Client, nameServers []string) *Admin {
	return &Admin{client: client, nameServers: nameServers}
}

func decodeBody[T any](cmd *Command) (*T, error) {
	if len(cmd.Body) == 0 {
		return nil, fmt.Errorf("empty response body")
	}
	var v T
	// repairBareObjectKeys is a no-op on standards-compliant JSON and only
	// rewrites the unquoted numeric map keys emitted by the Java server.
	if err := json.Unmarshal(repairBareObjectKeys(cmd.Body), &v); err != nil {
		return nil, fmt.Errorf("decode body: %w", err)
	}
	return &v, nil
}

// ClusterInfo fetches the whole cluster topology from a NameServer (code 106).
func (a *Admin) ClusterInfo() (*ClusterInfo, error) {
	cmd, err := a.client.InvokeNameServer(a.nameServers, codeGetBrokerClusterInfo, nil, nil)
	if err != nil {
		return nil, err
	}
	return decodeBody[ClusterInfo](cmd)
}

// Topics lists every topic registered on the NameServer (code 206).
func (a *Admin) Topics() ([]string, error) {
	cmd, err := a.client.InvokeNameServer(a.nameServers, codeGetAllTopicListFromNameserver, nil, nil)
	if err != nil {
		return nil, err
	}
	body, err := decodeBody[topicListBody](cmd)
	if err != nil {
		return nil, err
	}
	return body.TopicList, nil
}

// TopicRoute fetches routing data for one topic (code 105).
func (a *Admin) TopicRoute(topic string) (*TopicRouteData, error) {
	ext := map[string]string{"topic": topic}
	cmd, err := a.client.InvokeNameServer(a.nameServers, codeGetRouteinfoByTopic, ext, nil)
	if err != nil {
		return nil, err
	}
	return decodeBody[TopicRouteData](cmd)
}

// DeleteTopic removes a topic from the NameServer (code 216). An empty
// clusterName deletes the route from every cluster.
func (a *Admin) DeleteTopic(topic, clusterName string) error {
	ext := map[string]string{"topic": topic, "clusterName": clusterName}
	_, err := a.client.InvokeNameServer(a.nameServers, codeDeleteTopicInNamesrv, ext, nil)
	return err
}

// BrokerRuntime returns the runtime properties of one broker (code 28).
func (a *Admin) BrokerRuntime(addr string) (map[string]string, error) {
	cmd, err := a.client.Invoke(addr, codeGetBrokerRuntimeInfo, nil, nil)
	if err != nil {
		return nil, err
	}
	if err := cmd.CheckResponse(); err != nil {
		return nil, err
	}
	body, err := decodeBody[kvTable](cmd)
	if err != nil {
		return nil, err
	}
	return body.Table, nil
}

// CreateTopic creates a topic on the master broker at addr (code 17).
func (a *Admin) CreateTopic(addr, topic string, queueNums int) error {
	ext := map[string]string{
		"topic":           topic,
		"defaultTopic":    defaultSystemTopic,
		"readQueueNums":   strconv.Itoa(queueNums),
		"writeQueueNums":  strconv.Itoa(queueNums),
		"perm":            strconv.Itoa(permReadWrite),
		"topicFilterType": "SINGLE_TAG",
		"topicSysFlag":    "0",
		"order":           "false",
	}
	cmd, err := a.client.Invoke(addr, codeUpdateAndCreateTopic, ext, nil)
	if err != nil {
		return err
	}
	return cmd.CheckResponse()
}

// MaxOffset returns the max offset of one message queue (code 30).
func (a *Admin) MaxOffset(addr, brokerName, topic string, queueID int) (int64, error) {
	return a.offsetRequest(codeGetMaxOffset, addr, brokerName, topic, queueID, "")
}

// MinOffset returns the min offset of one message queue (code 31).
func (a *Admin) MinOffset(addr, brokerName, topic string, queueID int) (int64, error) {
	return a.offsetRequest(codeGetMinOffset, addr, brokerName, topic, queueID, "")
}

// ConsumerOffset returns a consumer group's committed offset for one queue
// (code 14). A missing offset (new group) is reported as -1 without error.
func (a *Admin) ConsumerOffset(addr, group, brokerName, topic string, queueID int) (int64, error) {
	cmd, err := a.client.Invoke(addr, codeQueryConsumerOffset, map[string]string{
		"consumerGroup": group,
		"topic":         topic,
		"queueId":       strconv.Itoa(queueID),
	}, nil)
	if err != nil {
		return -1, err
	}
	if cmd.Code != responseSuccess {
		return -1, nil
	}
	return parseOffset(cmd.ExtFields)
}

// PullResult is the parsed outcome of a PULL_MESSAGE (code 11) call.
type PullResult struct {
	// Code is the broker ResponseCode (0 success, 19 not found, 21 offset moved).
	Code            int32
	Remark          string
	NextBeginOffset int64
	MinOffset       int64
	MaxOffset       int64
	Messages        []*StoredMessage
}

// PullMessages browses messages of one queue starting at offset (code 11).
// The header field names mirror PullMessageRequestHeader in rocketmq-all-4.9.7.
//
// sysFlag carries FLAG_SUBSCRIPTION (0x4) only, matching
// DefaultMQPullConsumerImpl.buildSysFlag(false, block=false, true, false):
// the broker then builds the SubscriptionData inline from the request's
// "subscription" field instead of looking up the online consumer group's
// registered version. With sysFlag=0 the broker compares subVersion against
// the live consumer heartbeat and answers SUBSCRIPTION_NOT_LATEST (25),
// which returns no messages. Long polling stays disabled
// (no FLAG_SUSPEND, suspendTimeoutMillis=0) so this behaves as a dashboard
// browse rather than a blocking consumer. For TAG expressions the official
// client sends subVersion=0.
func (a *Admin) PullMessages(addr, group, topic string, queueID int32, offset int64, maxNums int32) (*PullResult, error) {
	ext := map[string]string{
		"consumerGroup":        group,
		"topic":                topic,
		"queueId":              strconv.Itoa(int(queueID)),
		"queueOffset":          strconv.FormatInt(offset, 10),
		"maxMsgNums":           strconv.Itoa(int(maxNums)),
		"sysFlag":              "4",
		"commitOffset":         "0",
		"suspendTimeoutMillis": "0",
		"subscription":         "*",
		"subVersion":           "0",
		"expressionType":       "TAG",
	}
	cmd, err := a.client.Invoke(addr, codePullMessage, ext, nil)
	if err != nil {
		return nil, err
	}
	res := &PullResult{Code: int32(cmd.Code), Remark: cmd.Remark}
	res.NextBeginOffset = parseExtOffset(cmd.ExtFields, "nextBeginOffset")
	res.MinOffset = parseExtOffset(cmd.ExtFields, "minOffset")
	res.MaxOffset = parseExtOffset(cmd.ExtFields, "maxOffset")
	if cmd.Code == responseSuccess && len(cmd.Body) > 0 {
		msgs, derr := DecodeMessageBatch(cmd.Body)
		if derr != nil {
			return nil, fmt.Errorf("decode pulled messages: %w", derr)
		}
		res.Messages = msgs
	}
	return res, nil
}

// parseExtOffset reads an optional int64 offset from response extFields.
func parseExtOffset(ext map[string]string, key string) int64 {
	raw, ok := ext[key]
	if !ok {
		return -1
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return -1
	}
	return n
}

// offsetRequest handles GET_MAX_OFFSET / GET_MIN_OFFSET whose answer is
// carried in the response header extFields ("offset").
func (a *Admin) offsetRequest(code int, addr, brokerName, topic string, queueID int, _ string) (int64, error) {
	ext := map[string]string{
		"topic":   topic,
		"queueId": strconv.Itoa(queueID),
		"bname":   brokerName,
	}
	cmd, err := a.client.Invoke(addr, code, ext, nil)
	if err != nil {
		return -1, err
	}
	if err := cmd.CheckResponse(); err != nil {
		return -1, err
	}
	return parseOffset(cmd.ExtFields)
}

func parseOffset(ext map[string]string) (int64, error) {
	raw, ok := ext["offset"]
	if !ok {
		return -1, fmt.Errorf("offset missing in response header")
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return -1, fmt.Errorf("parse offset %q: %w", raw, err)
	}
	return n, nil
}

// SubscriptionGroups returns all subscription groups configured on a broker
// (code 201).
func (a *Admin) SubscriptionGroups(addr string) (map[string]SubscriptionGroupConfig, error) {
	cmd, err := a.client.Invoke(addr, codeGetAllSubscriptionGroupConf, nil, nil)
	if err != nil {
		return nil, err
	}
	if err := cmd.CheckResponse(); err != nil {
		return nil, err
	}
	body, err := decodeBody[subscriptionGroupWrapper](cmd)
	if err != nil {
		return nil, err
	}
	return body.SubscriptionGroupTable, nil
}

// ConsumerConnectionList returns live consumer connections and their
// subscriptions for one group (code 203).
func (a *Admin) ConsumerConnectionList(addr, group string) (*ConsumerConnection, error) {
	cmd, err := a.client.Invoke(addr, codeGetConsumerConnectionList, map[string]string{
		"consumerGroup": group,
	}, nil)
	if err != nil {
		return nil, err
	}
	if err := cmd.CheckResponse(); err != nil {
		return nil, err
	}
	return decodeBody[ConsumerConnection](cmd)
}

// MasterAddr picks the master (brokerId 0) address from BrokerData.
func MasterAddr(bd BrokerData) (string, bool) {
	addr, ok := bd.BrokerAddrs["0"]
	return addr, ok
}
