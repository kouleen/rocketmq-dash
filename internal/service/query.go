package service

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/kouleen/rocketmq-dash/internal/rocketmq"
)

// traceTopicName mirrors TopicValidator.RMQ_SYS_TRACE_TOPIC in
// rocketmq-all-4.9.7: every client with enableMsgTrace=true writes its
// send/consume audit records there.
const traceTopicName = "RMQ_SYS_TRACE_TOPIC"

// defaultQueryMaxNum bounds one IndexFile lookup so a hot key cannot pull
// an unbounded batch through the dashboard.
const defaultQueryMaxNum = 32

// masterBroker is one resolved write target for a topic.
type masterBroker struct {
	name string
	addr string
}

// resolveMasters returns every master broker currently in the cluster,
// preferring masters that host the given topic (route order) and appending
// the rest. The topic argument may be empty for cluster-wide lookups.
func (s *LiveService) resolveMasters(topic string) ([]masterBroker, error) {
	info, err := s.admin.ClusterInfo()
	if err != nil {
		return nil, err
	}
	hosting := map[string]struct{}{}
	ordered := make([]masterBroker, 0)
	if topic != "" {
		if route, rerr := s.admin.TopicRoute(topic); rerr == nil {
			for _, qd := range route.QueueDatas {
				bd, ok := info.BrokerAddrTable[qd.BrokerName]
				if !ok {
					continue
				}
				addr, ok := rocketmq.MasterAddr(bd)
				if !ok {
					continue
				}
				hosting[qd.BrokerName] = struct{}{}
				ordered = append(ordered, masterBroker{name: qd.BrokerName, addr: addr})
			}
		}
	}
	names := make([]string, 0, len(info.BrokerAddrTable))
	for name := range info.BrokerAddrTable {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if _, ok := hosting[name]; ok {
			continue
		}
		if addr, ok := rocketmq.MasterAddr(info.BrokerAddrTable[name]); ok {
			ordered = append(ordered, masterBroker{name: name, addr: addr})
		}
	}
	if len(ordered) == 0 {
		return nil, fmt.Errorf("集群中没有可用的 Master Broker")
	}
	return ordered, nil
}

// QueryMessageByID resolves an offsetMsgId to one stored message via
// VIEW_MESSAGE_BY_ID (code 33). The address embedded in the MsgID is tried
// first; when it is not directly reachable (e.g. container-internal IP),
// the lookup fans out to every known master broker.
func (s *LiveService) QueryMessageByID(_ context.Context, msgID string) (*MessageView, error) {
	id := strings.TrimSpace(msgID)
	if id == "" {
		return nil, fmt.Errorf("MsgID 不能为空")
	}
	embeddedAddr, _, physicalOffset, err := rocketmq.DecodeMessageID(id)
	if err != nil {
		return nil, err
	}

	tryView := func(addr string) (*rocketmq.StoredMessage, error) {
		return s.admin.ViewMessageByID(addr, physicalOffset)
	}
	if msg, err := tryView(embeddedAddr); err == nil {
		view := toMessageView(msg, ConsumeStatusUnknown)
		return &view, nil
	}

	masters, err := s.resolveMasters("")
	if err != nil {
		return nil, err
	}
	var lastErr error
	for _, mb := range masters {
		if mb.addr == embeddedAddr {
			continue
		}
		msg, verr := tryView(mb.addr)
		if verr == nil {
			view := toMessageView(msg, ConsumeStatusUnknown)
			return &view, nil
		}
		lastErr = verr
	}
	if lastErr != nil {
		return nil, fmt.Errorf("按 MsgID 查询失败：%w", lastErr)
	}
	return nil, fmt.Errorf("按 MsgID 查询失败：所有 Broker 均无此消息")
}

// QueryMessageByKey searches the broker IndexFile by message KEYS within a
// time window (QUERY_MESSAGE, code 12). Keys must have been set when the
// message was produced.
func (s *LiveService) QueryMessageByKey(_ context.Context, req QueryMessageByKeyRequest) (*MessagePage, error) {
	topic := strings.TrimSpace(req.Topic)
	key := strings.TrimSpace(req.Key)
	if topic == "" {
		return nil, fmt.Errorf("请选择 Topic")
	}
	if key == "" {
		return nil, fmt.Errorf("请输入要查询的 Key")
	}
	end := req.End
	if end <= 0 {
		end = time.Now().UnixMilli()
	}
	begin := req.Begin
	if begin <= 0 || begin > end {
		// IndexFile retention follows the broker fileReservedTime; default
		// to the last 24h, which is covered by the standard 72h retention.
		begin = end - 24*time.Hour.Milliseconds()
	}
	maxNum := req.MaxNum
	if maxNum <= 0 {
		maxNum = defaultQueryMaxNum
	}

	masters, err := s.resolveMasters(topic)
	if err != nil {
		return nil, err
	}
	page := &MessagePage{Topic: topic, Group: "", Messages: []MessageView{}}
	seen := map[string]struct{}{}
	for _, mb := range masters {
		msgs, qerr := s.admin.QueryMessages(mb.addr, topic, key, maxNum, begin, end)
		if qerr != nil {
			return nil, qerr
		}
		for _, m := range msgs {
			if _, dup := seen[m.MsgID]; dup {
				continue
			}
			seen[m.MsgID] = struct{}{}
			page.Messages = append(page.Messages, toMessageView(m, ConsumeStatusUnknown))
		}
	}
	sort.Slice(page.Messages, func(i, j int) bool {
		return page.Messages[i].StoreTime > page.Messages[j].StoreTime
	})
	if len(page.Messages) > maxNum {
		page.Messages = page.Messages[:maxNum]
	}
	if len(page.Messages) == 0 {
		page.Note = fmt.Sprintf("时间窗口内未查到 Key 为 %q 的消息（索引仅保留消息未过期期间的数据）", key)
	}
	return page, nil
}

// QueryMessageTrace replays RMQ_SYS_TRACE_TOPIC records referencing the
// message and decodes the produce / consume audit trail. Both ids are
// queried because trace messages are indexed under the client uniq id
// (UNIQ_KEY) while the detail view surfaces the broker offsetMsgId; the
// decoded body carries both. An empty slice means trace is disabled on the
// clients or the records have aged out with the trace topic.
func (s *LiveService) QueryMessageTrace(_ context.Context, msgID, uniqID string) ([]MessageTraceEvent, error) {
	offsetID := strings.TrimSpace(msgID)
	uniq := strings.TrimSpace(uniqID)
	if offsetID == "" && uniq == "" {
		return nil, fmt.Errorf("MsgID 不能为空")
	}
	keys := make([]string, 0, 2)
	for _, k := range []string{uniq, offsetID} {
		if k == "" {
			continue
		}
		dup := false
		for _, existing := range keys {
			if existing == k {
				dup = true
				break
			}
		}
		if !dup {
			keys = append(keys, k)
		}
	}
	end := time.Now().UnixMilli()
	begin := end - 72*time.Hour.Milliseconds()

	masters, err := s.resolveMasters(traceTopicName)
	if err != nil {
		return nil, err
	}
	events := make([]MessageTraceEvent, 0)
	for _, mb := range masters {
		for _, key := range keys {
			msgs, qerr := s.admin.QueryMessages(mb.addr, traceTopicName, key, defaultQueryMaxNum, begin, end)
			if qerr != nil {
				return nil, qerr
			}
			for _, m := range msgs {
				events = append(events, parseTraceBody(string(m.Body))...)
			}
		}
	}
	// Keep only records that actually reference this message; defensive
	// filtering since the IndexFile lookup is already key-exact.
	filtered := events[:0]
	for _, ev := range events {
		if ev.OffsetMsgID == offsetID || ev.MsgID == uniq ||
			(offsetID != "" && ev.MsgID == offsetID) || (uniq != "" && ev.OffsetMsgID == uniq) {
			filtered = append(filtered, ev)
		}
	}
	sort.Slice(filtered, func(i, j int) bool {
		if filtered[i].Timestamp != filtered[j].Timestamp {
			return filtered[i].Timestamp < filtered[j].Timestamp
		}
		return filtered[i].TraceType < filtered[j].TraceType
	})
	return filtered, nil
}
