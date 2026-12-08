package cli

import (
	"bufio"
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestRelayLinesReportsLines(t *testing.T) {
	var lines []string
	if err := relayLines(strings.NewReader("a\nb\n"), func(line string) { lines = append(lines, line) }); err != nil {
		t.Fatal(err)
	}
	if strings.Join(lines, ",") != "a,b" {
		t.Fatalf("got %q", lines)
	}
}

func TestRelayLinesDrainsReaderOnOversizedLine(t *testing.T) {
	var input bytes.Buffer
	input.WriteString("first\n")
	input.WriteString(strings.Repeat("x", bufio.MaxScanTokenSize+1))
	input.WriteString("\nlast\n")
	var lines []string
	err := relayLines(&input, func(line string) { lines = append(lines, line) })
	if !errors.Is(err, bufio.ErrTooLong) {
		t.Fatalf("expected ErrTooLong, got %v", err)
	}
	if len(lines) != 1 || lines[0] != "first" {
		t.Fatalf("got %q", lines)
	}
	if input.Len() != 0 {
		t.Fatalf("reader not drained: %d bytes left", input.Len())
	}
}
