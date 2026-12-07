package service

import (
	"strconv"
	"strings"
)

// Trace wire separators, matching TraceConstants in rocketmq-all-4.9.7:
// CONTENT_SPLITOR=0x01 separates fields, FIELD_SPLITOR=0x02 separates records.
const (
	traceFieldSep  = "\x01"
	traceRecordSep = "\x02"
)

// Trace type names emitted by TraceDataEncoder.encoderFromContextBean.
const (
	traceTypePub       = "Pub"
	traceTypeSubBefore = "SubBefore"
	traceTypeSubAfter  = "SubAfter"
)

// parseTraceBody decodes one RMQ_SYS_TRACE_TOPIC message body. A single body
// may carry several records (SubBefore/SubAfter pairs, sometimes Pub), so
// the result is a slice. Field positions follow TraceDataEncoder in
// rocketmq-all-4.9.7 exactly; malformed records are skipped so one bad frame
// never hides the rest of the audit trail.
func parseTraceBody(body string) []MessageTraceEvent {
	events := make([]MessageTraceEvent, 0)
	for _, record := range strings.Split(body, traceRecordSep) {
		if record == "" {
			continue
		}
		f := strings.Split(record, traceFieldSep)
		if len(f) == 0 {
			continue
		}
		switch f[0] {
		case traceTypePub:
			// Pub, ts, regionId, group, topic, msgId, tags, keys,
			// storeHost, bodyLength, costTime, msgType,
			// [offsetMsgId,] success (13/14/15 fields by version).
			if len(f) < 13 {
				continue
			}
			ev := MessageTraceEvent{
				TraceType:  traceTypePub,
				Timestamp:  atoi64(f[1]),
				GroupName:  f[3],
				Topic:      f[4],
				MsgID:      f[5],
				Keys:       f[7],
				StoreHost:  f[8],
				BodyLength: int(atoi64(f[9])),
				CostTime:   atoi64(f[10]),
			}
			if len(f) >= 14 {
				ev.OffsetMsgID = f[12]
				ev.Success = parseTraceBool(f[13])
			} else {
				ev.Success = parseTraceBool(f[12])
			}
			events = append(events, ev)
		case traceTypeSubBefore:
			// SubBefore, ts, regionId, group, requestId, msgId,
			// retryTimes, keys (8 fields; no offsetMsgId in 4.9.7).
			if len(f) < 8 {
				continue
			}
			events = append(events, MessageTraceEvent{
				TraceType:  traceTypeSubBefore,
				Timestamp:  atoi64(f[1]),
				GroupName:  f[3],
				MsgID:      f[5],
				RetryTimes: int(atoi64(f[6])),
				Keys:       f[7],
			})
		case traceTypeSubAfter:
			// SubAfter, requestId, msgId, costTime, success, keys,
			// contextCode, [ts, groupName] (7 fields for CLOUD channel,
			// 9 for the default non-cloud channel in 4.9.7).
			if len(f) < 7 {
				continue
			}
			ev := MessageTraceEvent{
				TraceType:   traceTypeSubAfter,
				MsgID:       f[2],
				CostTime:    atoi64(f[3]),
				Success:     parseTraceBool(f[4]),
				Keys:        f[5],
				ContextCode: int(atoi64(f[6])),
			}
			if len(f) >= 9 {
				ev.Timestamp = atoi64(f[7])
				ev.GroupName = f[8]
			}
			events = append(events, ev)
		default:
			// EndTransaction and unknown future types are irrelevant to
			// the produce/consume audit view.
			continue
		}
	}
	return events
}

// parseTraceBool maps the wire "true"/"false" token onto *bool; any other
// value leaves the pointer nil so the UI shows an unknown outcome.
func parseTraceBool(s string) *bool {
	switch s {
	case "true":
		ok := true
		return &ok
	case "false":
		ok := false
		return &ok
	default:
		return nil
	}
}

func atoi64(s string) int64 {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return n
}
