package logging

import (
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// Level represents log severity.
type Level uint8

const (
	LevelDebug Level = 0
	LevelInfo  Level = 1
	LevelWarn  Level = 2
	LevelError Level = 3
	LevelFatal Level = 4
)

// Logger provides structured logging with levels and fields.
type Logger struct {
	mu     sync.Mutex
	output io.Writer
	level  Level
	fields map[string]string
	name   string
}

// New creates a new logger with the given name and minimum level.
func New(name string, level Level) *Logger {
	return &Logger{
		output: os.Stdout,
		level:  level,
		fields: make(map[string]string),
		name:   name,
	}
}

// SetOutput changes the output writer.
func (l *Logger) SetOutput(w io.Writer) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.output = w
}

// SetLevel changes the minimum log level.
func (l *Logger) SetLevel(level Level) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.level = level
}

// WithField returns a new logger with an additional field.
func (l *Logger) WithField(key, value string) *Logger {
	l.mu.Lock()
	defer l.mu.Unlock()

	newFields := make(map[string]string, len(l.fields)+1)
	for k, v := range l.fields {
		newFields[k] = v
	}
	newFields[key] = value

	return &Logger{
		output: l.output,
		level:  l.level,
		fields: newFields,
		name:   l.name,
	}
}

// WithFields returns a new logger with additional fields.
func (l *Logger) WithFields(fields map[string]string) *Logger {
	l.mu.Lock()
	defer l.mu.Unlock()

	newFields := make(map[string]string, len(l.fields)+len(fields))
	for k, v := range l.fields {
		newFields[k] = v
	}
	for k, v := range fields {
		newFields[k] = v
	}

	return &Logger{
		output: l.output,
		level:  l.level,
		fields: newFields,
		name:   l.name,
	}
}

// Debug logs at debug level.
func (l *Logger) Debug(msg string) {
	l.log(LevelDebug, msg)
}

// Info logs at info level.
func (l *Logger) Info(msg string) {
	l.log(LevelInfo, msg)
}

// Warn logs at warn level.
func (l *Logger) Warn(msg string) {
	l.log(LevelWarn, msg)
}

// Error logs at error level.
func (l *Logger) Error(msg string) {
	l.log(LevelError, msg)
}

// Fatal logs at fatal level.
func (l *Logger) Fatal(msg string) {
	l.log(LevelFatal, msg)
}

func (l *Logger) log(level Level, msg string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if level < l.level {
		return
	}

	var b strings.Builder
	b.WriteString(time.Now().Format("2006-01-02T15:04:05.000Z07:00"))
	b.WriteString(" ")
	b.WriteString(level.String())
	b.WriteString(" [")
	b.WriteString(l.name)
	b.WriteString("] ")
	b.WriteString(msg)

	if len(l.fields) > 0 {
		keys := make([]string, 0, len(l.fields))
		for k := range l.fields {
			keys = append(keys, k)
		}
		sort.Strings(keys)

		for _, k := range keys {
			b.WriteString(" ")
			b.WriteString(k)
			b.WriteString("=")
			b.WriteString(l.fields[k])
		}
	}

	b.WriteString("\n")
	fmt.Fprint(l.output, b.String())
}

// String returns the level name.
func (lvl Level) String() string {
	switch lvl {
	case LevelDebug:
		return "DEBUG"
	case LevelInfo:
		return "INFO"
	case LevelWarn:
		return "WARN"
	case LevelError:
		return "ERROR"
	case LevelFatal:
		return "FATAL"
	default:
		return "UNKNOWN"
	}
}

// ParseLevel converts a string to a Level.
func ParseLevel(s string) Level {
	switch strings.ToUpper(s) {
	case "DEBUG":
		return LevelDebug
	case "INFO":
		return LevelInfo
	case "WARN", "WARNING":
		return LevelWarn
	case "ERROR":
		return LevelError
	case "FATAL":
		return LevelFatal
	default:
		return LevelInfo
	}
}