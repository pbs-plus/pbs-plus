//go:build linux

package tasklog

import (
	"bufio"
	"os"
	"strings"
)

const (
	DefaultLogLimit = 500
	MaxLogLimit     = 5000
)

type LogLine struct {
	Line int    `json:"line"`
	Text string `json:"text"`
}

// ReadTaskLog reads lines from a task's log file using 1-based line numbers.
// When tail > 0, it returns up to the last tail lines (clamped to MaxLogLimit).
// Otherwise it returns up to limit lines starting at start.
func ReadTaskLog(upid string, start, limit, tail int) ([]LogLine, int, error) {
	logPath, err := UPIDLogPath(upid)
	if err != nil {
		return nil, 0, err
	}

	f, err := os.Open(logPath)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = f.Close() }()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	if tail > 0 {
		if tail > MaxLogLimit {
			tail = MaxLogLimit
		}
		ring := make([]LogLine, tail)
		total := 0
		for scanner.Scan() {
			total++
			text := strings.TrimRight(scanner.Text(), "\r")
			ring[(total-1)%tail] = LogLine{Line: total, Text: text}
		}
		if err := scanner.Err(); err != nil {
			return nil, 0, err
		}
		count := min(total, tail)
		lines := make([]LogLine, 0, count)
		first := total - count
		for i := range count {
			lines = append(lines, ring[(first+i)%tail])
		}
		return lines, total, nil
	}

	if start < 1 {
		start = 1
	}
	if limit <= 0 {
		limit = DefaultLogLimit
	}
	if limit > MaxLogLimit {
		limit = MaxLogLimit
	}

	lines := make([]LogLine, 0)
	total := 0
	for scanner.Scan() {
		total++
		if total >= start && len(lines) < limit {
			text := strings.TrimRight(scanner.Text(), "\r")
			lines = append(lines, LogLine{Line: total, Text: text})
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, 0, err
	}
	return lines, total, nil
}
