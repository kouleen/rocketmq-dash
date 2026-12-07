package service

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/kouleen/rocketmq-dash/internal/rocketmq"
)

// maxCollectorConcurrency bounds parallel broker RPCs so a large cluster
// cannot open an unbounded number of sockets during one snapshot.
const maxCollectorConcurrency = 6

// LiveService reads real data through the Remoting Admin client.
type LiveService struct {
	admin       *rocketmq.Admin
	nameServers []string
}

// NewLiveService wires a LiveService to an Admin client.
func NewLiveService(admin *rocketmq.Admin, nameServers []string) *LiveService {
	return &LiveService{admin: admin, nameServers: nameServers}
}

func (s *LiveService) Mode() string { return "live" }

// Snapshot collects topology, topics, broker runtime info and subscription
// groups. Per-broker failures degrade that single broker instead of failing
// the whole snapshot.
func (s *LiveService) Snapshot(ctx context.Context) (*Snapshot, error) {
	info, err := s.admin.ClusterInfo()
	if err != nil {
		return nil, err
	}
	topicNames, err := s.admin.Topics()
	if err != nil {
		return nil, err
	}

	snap := &Snapshot{
		Mode:        "live",
		GeneratedAt: time.Now(),
		NameServers: append([]string(nil), s.nameServers...),
	}

	// Clusters, sorted by name for stable output.
	clusterNames := make([]string, 0, len(info.ClusterAddrTable))
	for name, brokerNames := range info.ClusterAddrTable {
		clusterNames = append(clusterNames, name)
		sortedBrokers := append([]string(nil), brokerNames...)
		sort.Strings(sortedBrokers)
		snap.Clusters = append(snap.Clusters, ClusterView{Name: name, BrokerNames: sortedBrokers})
	}
	sort.Slice(snap.Clusters, func(i, j int) bool { return snap.Clusters[i].Name < snap.Clusters[j].Name })

	// Flatten every broker node; index by address for concurrent enrichment.
	views := make(map[string]*BrokerView)
	type masterJob struct {
		addr string
		name string
	}
	var masters []masterJob
	brokerNames := make([]string, 0, len(info.BrokerAddrTable))
	for name := range info.BrokerAddrTable {
		brokerNames = append(brokerNames, name)
	}
	sort.Strings(brokerNames)

	for _, name := range brokerNames {
		bd := info.BrokerAddrTable[name]
		ids := make([]string, 0, len(bd.BrokerAddrs))
		for id := range bd.BrokerAddrs {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			addr := bd.BrokerAddrs[id]
			view := &BrokerView{
				Name:     name,
				Cluster:  bd.Cluster,
				Address:  addr,
				BrokerID: id,
				Master:   id == "0",
				Status:   "online",
			}
			views[addr] = view
			if id == "0" {
				masters = append(masters, masterJob{addr: addr, name: name})
			}
		}
	}

	// Enrich masters concurrently: runtime properties + subscription groups.
	sem := make(chan struct{}, maxCollectorConcurrency)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var groupViews []GroupView
	var firstErr error

	for _, job := range masters {
		wg.Add(1)
		go func(job masterJob) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()

			rt, rtErr := s.admin.BrokerRuntime(job.addr)
			mu.Lock()
			if rtErr != nil {
				views[job.addr].Status = "error"
				if firstErr == nil {
					firstErr = rtErr
				}
			} else {
				views[job.addr].Runtime = rt
				// putTps/getTotalTps serialize as "1min 5min 10min" averages;
				// the UI shows the 1-minute figure while all three stay in Runtime.
				views[job.addr].PutTps = firstToken(rt["putTps"])
				views[job.addr].GetTps = firstToken(rt["getTotalTps"])
				views[job.addr].Version = firstNonEmpty(rt["brokerVersionDesc"], rt["brokerVersion"])
			}
			mu.Unlock()

			groups, gErr := s.admin.SubscriptionGroups(job.addr)
			if gErr == nil {
				mu.Lock()
				for _, cfg := range groups {
					groupViews = append(groupViews, GroupView{
						Name:          cfg.GroupName,
						ConsumeEnable: cfg.ConsumeEnable,
						RetryMaxTimes: cfg.RetryMaxTimes,
						Broker:        job.name,
					})
				}
				mu.Unlock()
			}
		}(job)
	}
	wg.Wait()

	addrs := make([]string, 0, len(views))
	for addr := range views {
		addrs = append(addrs, addr)
	}
	sort.Strings(addrs)
	for _, addr := range addrs {
		snap.Brokers = append(snap.Brokers, *views[addr])
	}

	sort.Strings(topicNames)
	for _, t := range topicNames {
		snap.Topics = append(snap.Topics, TopicView{Name: t, System: isSystemTopic(t)})
	}

	sort.Slice(groupViews, func(i, j int) bool { return groupViews[i].Name < groupViews[j].Name })
	snap.Groups = dedupGroups(groupViews)

	snap.Stats = StatsView{
		ClusterCount: len(snap.Clusters),
		BrokerCount:  len(snap.Brokers),
		MasterCount:  len(masters),
		TopicCount:   len(snap.Topics),
		GroupCount:   len(snap.Groups),
	}
	if firstErr != nil {
		snap.Error = firstErr.Error()
	}
	return snap, nil
}

// GroupProgress resolves live client connections (code 203), then walks
// every subscribed queue and compares max offset with the committed offset.
func (s *LiveService) GroupProgress(ctx context.Context, group string) (*GroupProgress, error) {
	info, err := s.admin.ClusterInfo()
	if err != nil {
		return nil, err
	}

	conn, err := s.findConsumerConnection(info, group)
	if err != nil {
		return nil, err
	}
	progress := &GroupProgress{
		Group:        group,
		Online:       conn != nil && len(conn.ConnectionSet) > 0,
		ConsumeType:  "",
		MessageModel: "",
		Queues:       []QueueProgress{},
	}
	if conn != nil {
		progress.ClientCount = len(conn.ConnectionSet)
		progress.ConsumeType = conn.ConsumeType
		progress.MessageModel = conn.MessageModel
	}

	topics := make([]string, 0)
	if conn != nil {
		for t := range conn.SubscriptionTable {
			topics = append(topics, t)
		}
	}
	sort.Strings(topics)

	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	var mu sync.Mutex

	for _, topic := range topics {
		route, err := s.admin.TopicRoute(topic)
		if err != nil {
			continue
		}
		for _, qd := range route.QueueDatas {
			bd, ok := info.BrokerAddrTable[qd.BrokerName]
			if !ok {
				continue
			}
			addr, ok := rocketmq.MasterAddr(bd)
			if !ok {
				continue
			}
			for qid := 0; qid < qd.ReadQueueNums; qid++ {
				wg.Add(1)
				go func(topic, brokerName, addr string, qid int) {
					defer wg.Done()
					select {
					case sem <- struct{}{}:
					case <-ctx.Done():
						return
					}
					defer func() { <-sem }()

					qp := QueueProgress{
						Topic:      topic,
						BrokerName: brokerName,
						QueueID:    qid,
						BrokerAddr: addr,
					}
					qp.MaxOffset, _ = s.admin.MaxOffset(addr, brokerName, topic, qid)
					qp.MinOffset, _ = s.admin.MinOffset(addr, brokerName, topic, qid)
					qp.ConsumerOffset, _ = s.admin.ConsumerOffset(addr, group, brokerName, topic, qid)
					switch {
					case qp.ConsumerOffset < 0:
						qp.Diff = max64(qp.MaxOffset-qp.MinOffset, 0)
					default:
						qp.Diff = max64(qp.MaxOffset-qp.ConsumerOffset, 0)
					}
					mu.Lock()
					progress.Queues = append(progress.Queues, qp)
					progress.TotalDiff += qp.Diff
					mu.Unlock()
				}(topic, qd.BrokerName, addr, qid)
			}
		}
	}
	wg.Wait()
	sort.Slice(progress.Queues, func(i, j int) bool {
		if progress.Queues[i].Topic != progress.Queues[j].Topic {
			return progress.Queues[i].Topic < progress.Queues[j].Topic
		}
		if progress.Queues[i].BrokerName != progress.Queues[j].BrokerName {
			return progress.Queues[i].BrokerName < progress.Queues[j].BrokerName
		}
		return progress.Queues[i].QueueID < progress.Queues[j].QueueID
	})
	return progress, nil
}

// maxBrowseQueues bounds how many queues one message browse fans out to.
const maxBrowseQueues = 16

// Messages browses stored messages with PULL_MESSAGE (code 11). When a
// consumer group is supplied, each message's queue offset is compared with
// the group's committed offset to mark consumed/pending status.
func (s *LiveService) Messages(ctx context.Context, q MessageQuery) (*MessagePage, error) {
	if q.Topic == "" {
		return nil, fmt.Errorf("topic is required")
	}
	if q.Group == "" {
		return nil, fmt.Errorf("请选择消费组后再浏览消息（Broker 拉取需要已存在的订阅组）")
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 16
	}
	if limit > 64 {
		limit = 64
	}
	position := q.Position
	if position != "earliest" {
		position = "latest"
	}

	route, err := s.admin.TopicRoute(q.Topic)
	if err != nil {
		return nil, err
	}
	if len(route.QueueDatas) == 0 {
		return nil, fmt.Errorf("topic %q has no routing queues", q.Topic)
	}
	info, err := s.admin.ClusterInfo()
	if err != nil {
		return nil, err
	}

	// Resolve the first master broker hosting the topic and its queue count.
	type queueTarget struct {
		brokerName string
		addr       string
		queueNums  int
	}
	var target queueTarget
	for _, qd := range route.QueueDatas {
		bd, ok := info.BrokerAddrTable[qd.BrokerName]
		if !ok {
			continue
		}
		addr, ok := rocketmq.MasterAddr(bd)
		if !ok {
			continue
		}
		target = queueTarget{brokerName: qd.BrokerName, addr: addr, queueNums: qd.ReadQueueNums}
		break
	}
	if target.addr == "" {
		return nil, fmt.Errorf("no master broker hosts topic %q", q.Topic)
	}
	if q.QueueID >= 0 && q.QueueID >= target.queueNums {
		return nil, fmt.Errorf("队列 Q%d 不存在：topic %q 在 broker %q 上仅有 %d 个读队列（合法范围 Q0~Q%d），请重新选择队列",
			q.QueueID, q.Topic, target.brokerName, target.queueNums, target.queueNums-1)
	}

	qids := make([]int, 0)
	if q.QueueID >= 0 {
		qids = append(qids, q.QueueID)
	} else {
		n := target.queueNums
		if n > maxBrowseQueues {
			n = maxBrowseQueues
		}
		for i := 0; i < n; i++ {
			qids = append(qids, i)
		}
	}
	perQueue := limit / len(qids)
	if limit%len(qids) != 0 || perQueue == 0 {
		perQueue++
	}

	sem := make(chan struct{}, maxCollectorConcurrency)
	var wg sync.WaitGroup
	var mu sync.Mutex
	page := &MessagePage{Topic: q.Topic, Group: q.Group, Position: position, Messages: []MessageView{}}
	var firstErr error

	for _, qid := range qids {
		wg.Add(1)
		go func(qid int) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()

			maxOffset, err := s.admin.MaxOffset(target.addr, target.brokerName, q.Topic, qid)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}
			minOffset, err := s.admin.MinOffset(target.addr, target.brokerName, q.Topic, qid)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}

			start := minOffset
			if position == "latest" {
				start = maxOffset - int64(perQueue)
				if start < minOffset {
					start = minOffset
				}
			}

			res, err := s.admin.PullMessages(target.addr, q.Group, q.Topic, int32(qid), start, int32(perQueue))
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}
			// Offset moved (e.g. expired messages): retry once at the
			// broker-suggested offset.
			if res.Code == int32(rocketmq.ResponsePullOffsetMoved) && res.NextBeginOffset >= 0 {
				res, err = s.admin.PullMessages(target.addr, q.Group, q.Topic, int32(qid), res.NextBeginOffset, int32(perQueue))
				if err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					return
				}
			}
			// Code 0 is success and 19 (PULL_NOT_FOUND) means the offset
			// legitimately holds no message. Anything else is a broker
			// rejection (e.g. 24/25 subscription mismatch, 26 missing
			// group): surface it instead of pretending the queue is empty.
			if res.Code != 0 && res.Code != int32(rocketmq.ResponsePullNotFound) {
				remark := res.Remark
				if remark == "" {
					remark = "broker returned no remark"
				}
				mu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("pull %s queue %d rejected: code=%d remark=%s", q.Topic, qid, res.Code, remark)
				}
				mu.Unlock()
				return
			}

			consumerOffset := int64(-1)
			if co, err := s.admin.ConsumerOffset(target.addr, q.Group, target.brokerName, q.Topic, qid); err == nil {
				consumerOffset = co
			}

			mu.Lock()
			defer mu.Unlock()
			if minOffset < page.MinOffset || page.MaxOffset == 0 {
				page.MinOffset = minOffset
			}
			if maxOffset > page.MaxOffset {
				page.MaxOffset = maxOffset
			}
			for _, m := range res.Messages {
				status := ConsumeStatusUnknown
				if consumerOffset >= 0 {
					if m.QueueOffset < consumerOffset {
						status = ConsumeStatusConsumed
					} else {
						status = ConsumeStatusPending
					}
				}
				page.Messages = append(page.Messages, toMessageView(m, status))
			}
		}(qid)
	}
	wg.Wait()
	if firstErr != nil && len(page.Messages) == 0 {
		return nil, firstErr
	}

	sort.Slice(page.Messages, func(i, j int) bool {
		if position == "earliest" {
			if page.Messages[i].StoreTime != page.Messages[j].StoreTime {
				return page.Messages[i].StoreTime < page.Messages[j].StoreTime
			}
			if page.Messages[i].QueueID != page.Messages[j].QueueID {
				return page.Messages[i].QueueID < page.Messages[j].QueueID
			}
			return page.Messages[i].QueueOffset < page.Messages[j].QueueOffset
		}
		if page.Messages[i].StoreTime != page.Messages[j].StoreTime {
			return page.Messages[i].StoreTime > page.Messages[j].StoreTime
		}
		if page.Messages[i].QueueID != page.Messages[j].QueueID {
			return page.Messages[i].QueueID < page.Messages[j].QueueID
		}
		return page.Messages[i].QueueOffset > page.Messages[j].QueueOffset
	})
	if len(page.Messages) > limit {
		page.Messages = page.Messages[:limit]
	}
	if len(page.Messages) == 0 {
		page.Note = "所选队列当前没有可拉取的消息"
	}
	return page, nil
}

// toMessageView converts a decoded CommitLog record into the UI view.
func toMessageView(m *rocketmq.StoredMessage, status string) MessageView {
	return MessageView{
		MsgID:          m.MsgID,
		Topic:          m.Topic,
		QueueID:        int(m.QueueID),
		QueueOffset:    m.QueueOffset,
		BornTime:       m.BornTimestamp,
		StoreTime:      m.StoreTimestamp,
		BornHost:       m.BornHost,
		StoreHost:      m.StoreHost,
		Tag:            m.Properties["TAGS"],
		Keys:           m.Properties["KEYS"],
		ReconsumeTimes: int(m.ReconsumeTimes),
		BodyLength:     len(m.Body),
		Body:           strings.ToValidUTF8(string(m.Body), "�"),
		Properties:     m.Properties,
		ConsumeStatus:  status,
	}
}

// findConsumerConnection asks each master for the group's connections and
// returns the first successful answer. A group without online consumers
// yields (nil, nil), not an error.
func (s *LiveService) findConsumerConnection(info *rocketmq.ClusterInfo, group string) (*rocketmq.ConsumerConnection, error) {
	for _, bd := range info.BrokerAddrTable {
		addr, ok := rocketmq.MasterAddr(bd)
		if !ok {
			continue
		}
		conn, err := s.admin.ConsumerConnectionList(addr, group)
		if err != nil {
			continue
		}
		return conn, nil
	}
	return nil, nil
}

// TopicRoute converts the Remoting route into the UI view.
func (s *LiveService) TopicRoute(_ context.Context, topic string) (*TopicRouteView, error) {
	route, err := s.admin.TopicRoute(topic)
	if err != nil {
		return nil, err
	}
	view := &TopicRouteView{Topic: topic, Queues: []QueueRoute{}}
	for _, qd := range route.QueueDatas {
		view.Queues = append(view.Queues, QueueRoute{
			BrokerName:     qd.BrokerName,
			ReadQueueNums:  qd.ReadQueueNums,
			WriteQueueNums: qd.WriteQueueNums,
			Perm:           qd.Perm,
		})
	}
	sort.Slice(view.Queues, func(i, j int) bool { return view.Queues[i].BrokerName < view.Queues[j].BrokerName })
	return view, nil
}

// CreateTopic picks the target master broker and issues code 17.
func (s *LiveService) CreateTopic(_ context.Context, req CreateTopicRequest) error {
	if req.Topic == "" {
		return fmt.Errorf("topic name is required")
	}
	if req.QueueNums <= 0 {
		req.QueueNums = 8
	}
	info, err := s.admin.ClusterInfo()
	if err != nil {
		return err
	}
	var bd rocketmq.BrokerData
	if req.BrokerName != "" {
		var ok bool
		bd, ok = info.BrokerAddrTable[req.BrokerName]
		if !ok {
			return fmt.Errorf("broker %q not found", req.BrokerName)
		}
	} else {
		names := make([]string, 0, len(info.BrokerAddrTable))
		for n := range info.BrokerAddrTable {
			names = append(names, n)
		}
		sort.Strings(names)
		if len(names) == 0 {
			return fmt.Errorf("no broker available")
		}
		bd = info.BrokerAddrTable[names[0]]
	}
	addr, ok := rocketmq.MasterAddr(bd)
	if !ok {
		return fmt.Errorf("master address of broker %q not found", bd.BrokerName)
	}
	return s.admin.CreateTopic(addr, req.Topic, req.QueueNums)
}

// DeleteTopic removes the topic route from the NameServer.
func (s *LiveService) DeleteTopic(_ context.Context, topic, cluster string) error {
	if topic == "" {
		return fmt.Errorf("topic name is required")
	}
	return s.admin.DeleteTopic(topic, cluster)
}

// SendMessage publishes one message to a master broker hosting the topic.
// The write queue is picked at random, mirroring the official producer's
// non-ordered send path. Tag and Keys are optional and translated into the
// broker's TAGS/KEYS message properties.
func (s *LiveService) SendMessage(_ context.Context, req SendMessageRequest) (*SendMessageView, error) {
	topic := strings.TrimSpace(req.Topic)
	if topic == "" {
		return nil, fmt.Errorf("topic is required")
	}
	if isSystemTopic(topic) {
		return nil, fmt.Errorf("系统 Topic %q 不允许手工发送消息", topic)
	}
	body := []byte(req.Body)
	if len(body) == 0 {
		return nil, fmt.Errorf("消息体不能为空")
	}
	tag := strings.TrimSpace(req.Tag)
	keys := strings.TrimSpace(req.Keys)
	if strings.ContainsAny(tag, "\x01\x02") || strings.ContainsAny(keys, "\x01\x02") {
		return nil, fmt.Errorf("Tag/Keys 不能包含控制字符 0x01/0x02")
	}

	route, err := s.admin.TopicRoute(topic)
	if err != nil {
		return nil, err
	}
	if len(route.QueueDatas) == 0 {
		return nil, fmt.Errorf("topic %q has no routing queues", topic)
	}
	info, err := s.admin.ClusterInfo()
	if err != nil {
		return nil, err
	}

	type queueTarget struct {
		brokerName  string
		addr        string
		writeQueues int
	}
	var target queueTarget
	for _, qd := range route.QueueDatas {
		bd, ok := info.BrokerAddrTable[qd.BrokerName]
		if !ok {
			continue
		}
		addr, ok := rocketmq.MasterAddr(bd)
		if !ok {
			continue
		}
		target = queueTarget{brokerName: qd.BrokerName, addr: addr, writeQueues: qd.WriteQueueNums}
		break
	}
	if target.addr == "" {
		return nil, fmt.Errorf("no master broker hosts topic %q", topic)
	}
	if target.writeQueues <= 0 {
		return nil, fmt.Errorf("topic %q has no writable queues on broker %q", topic, target.brokerName)
	}

	properties := make(map[string]string, 2)
	if tag != "" {
		properties["TAGS"] = tag
	}
	if keys != "" {
		properties["KEYS"] = keys
	}
	queueID := rand.Intn(target.writeQueues)
	res, err := s.admin.SendMessage(target.addr, target.brokerName, topic, queueID, properties, body)
	if err != nil {
		return nil, err
	}
	return &SendMessageView{
		MsgID:       res.MsgID,
		Topic:       topic,
		BrokerName:  target.brokerName,
		BrokerAddr:  target.addr,
		QueueID:     res.QueueID,
		QueueOffset: res.QueueOffset,
	}, nil
}

func dedupGroups(in []GroupView) []GroupView {
	seen := make(map[string]struct{}, len(in))
	out := make([]GroupView, 0, len(in))
	for _, g := range in {
		if _, ok := seen[g.Name]; ok {
			continue
		}
		seen[g.Name] = struct{}{}
		out = append(out, g)
	}
	return out
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// firstToken returns the first whitespace-delimited token. RocketMQ TPS
// fields pack several averages into one string, e.g. "0.0 0.0 0.0".
func firstToken(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return ""
	}
	if i := strings.IndexAny(v, " \t"); i >= 0 {
		return v[:i]
	}
	return v
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
