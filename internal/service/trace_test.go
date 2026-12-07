package service

import "testing"

const (
	uniqID    = "FDBDDC005EA103D40000000000000DE8772D18B4AAC2229E8ADE0005"
	offsetID  = "2408824E0D4E81905AB04943F46A542100002A9F0000000001DADED5"
	traceKeys = "11111111111111111"
	testGroup = "LOGIN-GROUP"
	testTopic = "LOGIN-TOPIC"
	storeHost = "kouleen.dpdns.org:10911"
)

// buildRecord joins fields with the SOH field separator exactly like
// TraceDataEncoder; records are concatenated with STX by the caller.
func buildRecord(fields ...string) string {
	out := ""
	for i, f := range fields {
		if i > 0 {
			out += traceFieldSep
		}
		out += f
	}
	return out
}

// TestParseTraceBodySubPair mirrors a real 4.9.7 wire capture: SubBefore
// has 8 fields and SubAfter 9, neither carries an offsetMsgId, and the
// client places the offsetMsgId in the msgId position.
func TestParseTraceBodySubPair(t *testing.T) {
	before := buildRecord(
		traceTypeSubBefore, "1796635215584", "null", testGroup, uniqID,
		offsetID, "0", traceKeys,
	)
	after := buildRecord(
		traceTypeSubAfter, uniqID, offsetID, "33", "true",
		traceKeys, "0", "1796635215617", testGroup,
	)
	body := before + traceRecordSep + after

	events := parseTraceBody(body)
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d: %+v", len(events), events)
	}

	b := events[0]
	if b.TraceType != traceTypeSubBefore || b.Timestamp != 1796635215584 ||
		b.GroupName != testGroup || b.MsgID != offsetID ||
		b.RetryTimes != 0 || b.Keys != traceKeys {
		t.Fatalf("SubBefore decoded wrong: %+v", b)
	}

	a := events[1]
	if a.TraceType != traceTypeSubAfter || a.Timestamp != 1796635215617 ||
		a.MsgID != offsetID || a.CostTime != 33 || a.ContextCode != 0 ||
		a.GroupName != testGroup || a.Keys != traceKeys {
		t.Fatalf("SubAfter base fields wrong: %+v", a)
	}
	if a.Success == nil || *a.Success != true {
		t.Fatalf("SubAfter success = %v, want true", a.Success)
	}
}

func TestParseTraceBodyPubAndFailure(t *testing.T) {
	pub := buildRecord(
		traceTypePub, "1796635215000", "null", "anonymous", testTopic,
		uniqID, "login", traceKeys, storeHost, "128", "5", "0", offsetID, "true",
	)
	failedAfter := buildRecord(
		traceTypeSubAfter, uniqID, offsetID, "87", "false",
		traceKeys, "1", "1796635215900", testGroup,
	)
	// Unknown record types and truncated frames must be ignored, not fail
	// the whole lookup.
	garbage := "EndTransaction" + traceFieldSep + "only-two" + traceFieldSep + "fields"
	truncated := traceTypeSubBefore + traceFieldSep + "1" + traceFieldSep + "null"

	body := pub + traceRecordSep + failedAfter + traceRecordSep +
		garbage + traceRecordSep + truncated

	events := parseTraceBody(body)
	if len(events) != 2 {
		t.Fatalf("expected 2 valid events, got %d: %+v", len(events), events)
	}
	p := events[0]
	if p.TraceType != traceTypePub || p.Topic != testTopic || p.StoreHost != storeHost ||
		p.BodyLength != 128 || p.CostTime != 5 || p.OffsetMsgID != offsetID {
		t.Fatalf("Pub decoded wrong: %+v", p)
	}
	if p.Success == nil || *p.Success != true {
		t.Fatalf("Pub success = %v, want true", p.Success)
	}
	f := events[1]
	if f.Success == nil || *f.Success != false {
		t.Fatalf("SubAfter success = %v, want false", f.Success)
	}
	if f.ContextCode != 1 || f.CostTime != 87 {
		t.Fatalf("SubAfter failure fields wrong: %+v", f)
	}
}

// TestParseTraceBodyCloudSubAfter covers the 7-field CLOUD access-channel
// variant, which omits the trailing timestamp and group name.
func TestParseTraceBodyCloudSubAfter(t *testing.T) {
	cloud := buildRecord(
		traceTypeSubAfter, "req-1", offsetID, "12", "true", traceKeys, "0",
	)
	events := parseTraceBody(cloud)
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	ev := events[0]
	if ev.Timestamp != 0 || ev.GroupName != "" || ev.CostTime != 12 {
		t.Fatalf("cloud SubAfter decoded wrong: %+v", ev)
	}
}

func TestParseTraceBodyEmpty(t *testing.T) {
	if got := parseTraceBody(""); len(got) != 0 {
		t.Fatalf("empty body must yield no events, got %d", len(got))
	}
	// Trailing separator produces an empty final record, which is skipped.
	if got := parseTraceBody(traceRecordSep + traceRecordSep); len(got) != 0 {
		t.Fatalf("separator-only body must yield no events, got %d", len(got))
	}
}
