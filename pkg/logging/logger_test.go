package logging

import (
	"bytes"
	"strings"
	"sync"
	"testing"
)

func TestLoggerLevels(t *testing.T) {
	var buf bytes.Buffer
	l := New("test", LevelInfo)
	l.SetOutput(&buf)

	l.Debug("should not appear")
	if buf.Len() != 0 {
		t.Error("Debug should be filtered at Info level")
	}

	l.Info("info message")
	if !strings.Contains(buf.String(), "info message") {
		t.Error("Info message should appear")
	}
	buf.Reset()

	l.Warn("warn message")
	if !strings.Contains(buf.String(), "warn message") {
		t.Error("Warn message should appear")
	}
	buf.Reset()

	l.Error("error message")
	if !strings.Contains(buf.String(), "error message") {
		t.Error("Error message should appear")
	}
}

func TestLoggerWithField(t *testing.T) {
	var buf bytes.Buffer
	l := New("test", LevelDebug)
	l.SetOutput(&buf)

	child := l.WithField("request_id", "abc-123")
	child.SetOutput(&buf)
	child.Info("handled request")

	output := buf.String()
	if !strings.Contains(output, "request_id=abc-123") {
		t.Errorf("expected field in output: %s", output)
	}
}

func TestLoggerWithFields(t *testing.T) {
	var buf bytes.Buffer
	l := New("test", LevelDebug)
	l.SetOutput(&buf)

	child := l.WithFields(map[string]string{"a": "1", "b": "2"})
	child.SetOutput(&buf)
	child.Info("multi-field")

	output := buf.String()
	if !strings.Contains(output, "a=1") || !strings.Contains(output, "b=2") {
		t.Errorf("expected fields in output: %s", output)
	}
}

func TestLoggerSetLevel(t *testing.T) {
	var buf bytes.Buffer
	l := New("test", LevelError)
	l.SetOutput(&buf)

	l.Warn("should not appear")
	if buf.Len() != 0 {
		t.Error("Warn should be filtered at Error level")
	}

	l.SetLevel(LevelWarn)
	l.Warn("should appear now")
	if !strings.Contains(buf.String(), "should appear now") {
		t.Error("Warn should appear after level change")
	}
}

func TestLoggerConcurrent(t *testing.T) {
	var buf bytes.Buffer
	l := New("concurrent", LevelDebug)
	l.SetOutput(&buf)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			l.Info("concurrent log")
		}(i)
	}
	wg.Wait()

	lines := strings.Count(buf.String(), "\n")
	if lines != 50 {
		t.Errorf("expected 50 log lines, got %d", lines)
	}
}

func TestLoggerNameInOutput(t *testing.T) {
	var buf bytes.Buffer
	l := New("myservice", LevelInfo)
	l.SetOutput(&buf)
	l.Info("test message")

	if !strings.Contains(buf.String(), "myservice") {
		t.Errorf("expected logger name in output: %s", buf.String())
	}
}

func TestLoggerFatal(t *testing.T) {
	var buf bytes.Buffer
	l := New("test", LevelDebug)
	l.SetOutput(&buf)
	l.Fatal("fatal error")

	if !strings.Contains(buf.String(), "FATAL") {
		t.Errorf("expected FATAL level: %s", buf.String())
	}
}