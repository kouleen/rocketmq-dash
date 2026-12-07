package service

import "testing"

func TestIsSystemTopic(t *testing.T) {
	system := []string{
		"%RETRY%LOGIN-GROUP",
		"%DLQ%LOGIN-GROUP",
		"rmq_sys_trace",
		"SCHEDULE_TOPIC_XXXX",
		"TBW102",
	}
	for _, topic := range system {
		if !isSystemTopic(topic) {
			t.Errorf("isSystemTopic(%q) = false, want true", topic)
		}
	}
	user := []string{
		"LOGIN-TOPIC",
		"BenchmarkTest-User",
		"orders",
	}
	for _, topic := range user {
		if isSystemTopic(topic) {
			t.Errorf("isSystemTopic(%q) = true, want false", topic)
		}
	}
}
