package snapshot

import (
	"bufio"
	"bytes"
	"container/heap"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
)

const (
	externalSortRows        = 10000
	externalSortBytes       = 64 << 20
	maxMergeWidth           = 64
	MaxRecordBytes          = 16 << 20
	MaxSectionBytes   int64 = 8 << 30
	MaxRows                 = 100000000
)

func WriteSortedJSONL[T any](path string, rows []T, less func(T, T) bool) (count uint64, err error) {
	if len(rows) > MaxRows || less == nil {
		return 0, fmt.Errorf("invalid sort parameters")
	}
	var tempDir string
	var chunks []string
	var total int64
	mergeWidth := maxMergeWidth
	for start := 0; ; {
		chunk := mergeHeap[T]{less: less, records: make([]mergeRecord[T], 0, min(externalSortRows, len(rows)-start))}
		size := 0
		for i := start; i < len(rows) && len(chunk.records) < externalSortRows; i++ {
			raw, e := json.Marshal(rows[i])
			if e != nil {
				return 0, e
			}
			if len(raw) > MaxRecordBytes {
				return 0, fmt.Errorf("record exceeds %d bytes", MaxRecordBytes)
			}
			if size+len(raw)+1 > externalSortBytes {
				break
			}
			mergeWidth = min(mergeWidth, externalSortBytes/(len(raw)+1))
			size += len(raw) + 1
			chunk.records = append(chunk.records, mergeRecord[T]{value: rows[i], raw: raw})
		}
		total += int64(size)
		if total > MaxSectionBytes {
			return 0, fmt.Errorf("section too large")
		}
		sort.Sort(&chunk)
		start += len(chunk.records)
		if tempDir == "" && start == len(rows) {
			return writeDirect(path, chunk.records)
		}
		if tempDir == "" {
			tempDir, err = os.MkdirTemp(filepath.Dir(path), ".external-sort-*")
			if err != nil {
				return 0, err
			}
			defer func() { err = errors.Join(err, os.RemoveAll(tempDir)) }()
		}
		chunkPath := filepath.Join(tempDir, fmt.Sprintf("chunk-%08d.jsonl", len(chunks)))
		if _, err = writeDirect(chunkPath, chunk.records); err != nil {
			return 0, err
		}
		chunks = append(chunks, chunkPath)
		if start == len(rows) {
			break
		}
	}
	for pass := 0; len(chunks) > mergeWidth; pass++ {
		var next []string
		for start := 0; start < len(chunks); start += mergeWidth {
			end := start + mergeWidth
			if end > len(chunks) {
				end = len(chunks)
			}
			output := filepath.Join(tempDir, fmt.Sprintf("merge-%02d-%08d.jsonl", pass, len(next)))
			if _, mergeErr := mergeJSONL(output, chunks[start:end], less); mergeErr != nil {
				return 0, mergeErr
			}
			for _, input := range chunks[start:end] {
				if err := os.Remove(input); err != nil {
					return 0, err
				}
			}
			next = append(next, output)
		}
		chunks = next
	}
	count, err = mergeJSONL(path, chunks, less)
	if err == nil && count != uint64(len(rows)) {
		return count, fmt.Errorf("merge row count mismatch")
	}
	return count, err
}

func writeDirect[T any](path string, rows []mergeRecord[T]) (count uint64, err error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0400)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	writer := bufio.NewWriterSize(file, 256*1024)
	for _, row := range rows {
		if _, err := writer.Write(row.raw); err != nil {
			return count, err
		}
		if err := writer.WriteByte('\n'); err != nil {
			return count, err
		}
		count++
	}
	if err := writer.Flush(); err != nil {
		return count, err
	}
	return count, file.Sync()
}

type mergeRecord[T any] struct {
	value T
	raw   []byte
	input int
}

type mergeHeap[T any] struct {
	records []mergeRecord[T]
	less    func(T, T) bool
}

func (h *mergeHeap[T]) Len() int { return len(h.records) }
func (h *mergeHeap[T]) Less(i, j int) bool {
	left, right := h.records[i], h.records[j]
	if h.less(left.value, right.value) {
		return true
	}
	if h.less(right.value, left.value) {
		return false
	}
	if cmp := bytes.Compare(left.raw, right.raw); cmp != 0 {
		return cmp < 0
	}
	return left.input < right.input
}
func (h *mergeHeap[T]) Swap(i, j int)  { h.records[i], h.records[j] = h.records[j], h.records[i] }
func (h *mergeHeap[T]) Push(value any) { h.records = append(h.records, value.(mergeRecord[T])) }
func (h *mergeHeap[T]) Pop() any {
	last := len(h.records) - 1
	value := h.records[last]
	h.records = h.records[:last]
	return value
}

type mergeInput struct {
	file   *os.File
	reader *bufio.Scanner
}

func mergeJSONL[T any](path string, paths []string, less func(T, T) bool) (rows uint64, err error) {
	output, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0400)
	if err != nil {
		return 0, err
	}
	inputs := make([]mergeInput, 0, len(paths))
	defer func() {
		for _, input := range inputs {
			err = errors.Join(err, input.file.Close())
		}
		err = errors.Join(err, output.Close())
	}()
	queue := &mergeHeap[T]{less: less}
	for index, inputPath := range paths {
		file, openErr := os.Open(inputPath)
		if openErr != nil {
			return 0, openErr
		}
		scanner := bufio.NewScanner(file)
		scanner.Buffer(make([]byte, 64*1024), MaxRecordBytes+1)
		inputs = append(inputs, mergeInput{file: file, reader: scanner})
		record, readErr := readMergeRecord[T](inputs[index].reader, index)
		if readErr != nil && readErr != io.EOF {
			return 0, readErr
		}
		if readErr == nil {
			heap.Push(queue, record)
		}
	}
	writer := bufio.NewWriterSize(output, 256*1024)
	for queue.Len() > 0 {
		record := heap.Pop(queue).(mergeRecord[T])
		if _, writeErr := writer.Write(record.raw); writeErr != nil {
			return rows, writeErr
		}
		if writeErr := writer.WriteByte('\n'); writeErr != nil {
			return rows, writeErr
		}
		rows++
		next, readErr := readMergeRecord[T](inputs[record.input].reader, record.input)
		if readErr != nil && readErr != io.EOF {
			return rows, readErr
		}
		if readErr == nil {
			heap.Push(queue, next)
		}
	}
	if err := writer.Flush(); err != nil {
		return rows, err
	}
	return rows, output.Sync()
}

func readMergeRecord[T any](reader *bufio.Scanner, input int) (mergeRecord[T], error) {
	if !reader.Scan() {
		if err := reader.Err(); err != nil {
			return mergeRecord[T]{}, err
		}
		return mergeRecord[T]{}, io.EOF
	}
	raw := reader.Bytes()
	var value T
	if err := json.Unmarshal(raw, &value); err != nil {
		return mergeRecord[T]{}, err
	}
	return mergeRecord[T]{value: value, raw: raw, input: input}, nil
}
