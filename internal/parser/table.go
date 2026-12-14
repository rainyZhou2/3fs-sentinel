package parser

import (
	"bufio"
	"fmt"
	"io"
	"strings"
	"unicode"
)

const FormatVersion = "3fs-main-e23f2af-table-v1"

type column struct {
	name  string
	start int
}

type Table struct {
	reader  *bufio.Reader
	header  string
	columns []column
	line    int
	done    bool
}

func NewTable(r io.Reader) (*Table, error) {
	t := &Table{reader: bufio.NewReaderSize(r, 256*1024)}
	for {
		line, err := t.readLine()
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(line) == "" {
			continue
		}
		t.header = strings.TrimRight(line, " \t")
		t.columns = headerColumns(t.header)
		if len(t.columns) == 0 {
			return nil, fmt.Errorf("empty table header")
		}
		return t, nil
	}
}

func (t *Table) Next() ([]string, error) {
	if t.done {
		return nil, io.EOF
	}
	for {
		line, err := t.readLine()
		if err == io.EOF {
			t.done = true
			return nil, io.EOF
		}
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(line) == "" || strings.TrimRight(line, " \t") == t.header {
			continue
		}
		return t.split(line)
	}
}

func (t *Table) Header() []string {
	out := make([]string, len(t.columns))
	for i, c := range t.columns {
		out[i] = c.name
	}
	return out
}

func (t *Table) split(line string) ([]string, error) {
	line = strings.TrimRight(line, "\r")
	values := make([]string, len(t.columns))
	for i, c := range t.columns {
		if c.start >= len(line) {
			if i == len(t.columns)-1 || c.name == "Target" {
				values[i] = ""
				continue
			}
			return nil, fmt.Errorf("line %d is truncated before column %s", t.line, c.name)
		}
		end := len(line)
		if i+1 < len(t.columns) {
			end = t.columns[i+1].start
			if c.name == "Target" && t.columns[i+1].name == "Target" {
				end = min(len(line), end)
			}
		}
		if end < c.start || end > len(line) {
			return nil, fmt.Errorf("line %d has invalid fixed-width columns", t.line)
		}
		values[i] = strings.TrimSpace(line[c.start:end])
	}
	return values, nil
}

func (t *Table) readLine() (string, error) {
	var parts strings.Builder
	for {
		chunk, err := t.reader.ReadSlice('\n')
		if len(chunk)+parts.Len() > 16<<20 {
			return "", fmt.Errorf("line %d exceeds 16 MiB", t.line+1)
		}
		parts.Write(chunk)
		if err == bufio.ErrBufferFull {
			continue
		}
		line := parts.String()
		t.line++
		if len(line) > 16*1024*1024 {
			return "", fmt.Errorf("line %d exceeds 16 MiB", t.line)
		}
		line = strings.TrimSuffix(line, "\n")
		if err == io.EOF && line != "" {
			return line, nil
		}
		return line, err
	}
}

func headerColumns(header string) []column {
	var columns []column
	start := -1
	for i, r := range []byte(header) {
		if !unicode.IsSpace(rune(r)) && start < 0 {
			start = i
		}
		if unicode.IsSpace(rune(r)) && start >= 0 {
			columns = append(columns, column{name: header[start:i], start: start})
			start = -1
		}
	}
	if start >= 0 {
		columns = append(columns, column{name: header[start:], start: start})
	}
	return columns
}

func requireHeader(got []string, prefix []string) error {
	if len(got) < len(prefix) {
		return fmt.Errorf("header has %d columns, need at least %d", len(got), len(prefix))
	}
	for i := range prefix {
		if got[i] != prefix[i] {
			return fmt.Errorf("unsupported header column %d: got %q, want %q", i, got[i], prefix[i])
		}
	}
	return nil
}
