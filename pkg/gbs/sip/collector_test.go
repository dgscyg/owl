package sip

import (
	"testing"
	"time"
)

func TestRunRegistersKeyBeforeQueryCanWrite(t *testing.T) {
	collector := NewCollector(func(left, right *int) bool {
		return left == right
	})
	saved := make(chan []*int, 1)
	go collector.Start(func(_ string, data []*int) {
		saved <- data
	})

	collector.Run("device-1")
	value := 1
	collector.Write(&CollectorMsg[int]{Key: "device-1", Data: &value, Total: 1})

	select {
	case data := <-saved:
		if len(data) != 1 || *data[0] != value {
			t.Fatalf("目录响应未被完整收集: %#v", data)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("目录响应未在收集窗口内完成")
	}
}
