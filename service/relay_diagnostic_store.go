package service

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/logger"
	"github.com/gin-gonic/gin"
)

// Evidence is deliberately outside logs.other: it has a hard disk budget and
// a short retention independent of accounting log retention. Never write raw
// conversation data to the ordinary INFO/ERROR stream or database exports.
const diagnosticStoreBudget = 64 << 20
const diagnosticRecordLimit = 1 << 20
const diagnosticDataBudget = diagnosticStoreBudget - (8 << 20)
const diagnosticRetention = 24 * time.Hour

var diagnosticStoreLock sync.Mutex
var diagnosticSweepOnce sync.Once
var diagnosticIndexCache = make(map[string]*relayEvidenceIndex)
var diagnosticQueueOnce sync.Once
var diagnosticQueue = make(chan relayEvidenceJob, 64)
var diagnosticQueueBytes atomic.Int64
var diagnosticWritten atomic.Int64
var diagnosticRejected atomic.Int64

const diagnosticQueueBudget = 16 << 20

type relayEvidenceEntry struct {
	Name        string `json:"name"`
	SHA256      string `json:"sha256,omitempty"`
	Size        int64  `json:"size"`
	Created     int64  `json:"created"`
	Segment     string `json:"segment,omitempty"`
	Offset      int64  `json:"offset,omitempty"`
	SegmentSize int64  `json:"segment_size,omitempty"`
}
type relayEvidenceSegment struct{ Size, Created int64 }
type relayEvidenceIndex struct {
	TotalBytes int64
	NextExpiry int64
	Entries    map[string]relayEvidenceEntry
	Segments   map[string]relayEvidenceSegment
	Offset     int64
	Info       os.FileInfo
}
type relayEvidenceReadIndex struct {
	mu      sync.Mutex
	Entries map[string]relayEvidenceEntry
	Offset  int64
	Info    os.FileInfo
}

var diagnosticReadIndexes sync.Map

type relayEvidenceJob struct {
	Created int64
	Dir, ID string
	Data    []byte
	Done    chan error
}

// InitRelayDiagnosticStore reconciles legacy files once and starts a shared-dir
// writer. The directory must live on persistent storage supporting advisory locks
// and atomic rename when multiple replicas use it.
func InitRelayDiagnosticStore() {
	dir := os.Getenv("RELAY_DIAGNOSTICS_DIR")
	if dir == "" {
		return
	}
	if err := ensureRelayEvidenceDirectory(dir); err != nil {
		common.SysError(common.LogText("relay diagnostic store unavailable: %s", err.Error()))
		return
	}
	if err := pruneRelayEvidence(dir, 0); err != nil {
		common.SysError(common.LogText("relay diagnostic store unavailable: %s", err.Error()))
	}
	diagnosticQueueOnce.Do(func() { go runRelayEvidenceWriter() })
	diagnosticSweepOnce.Do(func() { go sweepRelayEvidence(dir) })
}

// RelayEvidenceStoreStats exposes bounded-queue accounting for health checks and
// isolated load verification; it contains no body or authentication material.
func RelayEvidenceStoreStats() map[string]int64 {
	return map[string]int64{"queued_bytes": diagnosticQueueBytes.Load(), "written": diagnosticWritten.Load(), "rejected": diagnosticRejected.Load()}
}

// DrainRelayEvidence is a shutdown barrier after HTTP requests have drained.
func DrainRelayEvidence(ctx context.Context) error {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for diagnosticQueueBytes.Load() != 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	return nil
}

func FinishRelayDiagnostics(c *gin.Context) {
	s := relayDiagnostics(c)
	if s == nil {
		return
	}
	s.mu.Lock()
	s.ClientStatus = c.Writer.Status()
	if s.Failure == nil && s.ClientStatus >= 400 {
		a := s.current
		if a == nil {
			a = &RelayAttempt{Attempt: s.attempt, ChannelID: s.channelID, MissingID: "no_upstream_attempt", secrets: s.secrets}
			s.Attempts = append(s.Attempts, a)
		}
		s.fail(a, "local_rejection", "client_error_status", fmt.Sprintf("client status %d", s.ClientStatus))
	}
	if s.Failure == nil || !s.capture {
		s.mu.Unlock()
		return
	}
	selected := s.channelFilter == nil
	for _, a := range s.Attempts {
		if s.channelFilter[a.ChannelID] {
			selected = true
		}
	}
	if !selected {
		s.mu.Unlock()
		return
	}
	s.OriginalRequest = redactRelayEvidence(string(s.original), s.secrets)
	for _, a := range s.Attempts {
		if a.CaptureReason != "enabled" {
			continue
		}
		a.FailureDetail = a.failureDetail
		a.FailureFragment = redactRelayEvidence(string(a.failureFragment), a.secrets)
		a.ErrorContext = redactRelayEvidence(string(a.errorContext), a.secrets)
		a.Request = redactRelayEvidence(string(a.request), a.secrets)
		a.ResponsePrefix = redactRelayEvidence(string(a.prefix), a.secrets)
		a.ResponseTail = redactRelayEvidence(string(a.tail), a.secrets)
	}
	data, err := common.Marshal(s)
	for _, a := range s.Attempts {
		if err != nil || len(data) <= diagnosticRecordLimit {
			break
		}
		a.Request = ""
		a.ResponsePrefix = ""
		a.ResponseTail = ""
		a.Truncated = true
		data, err = common.Marshal(s)
	}
	if err == nil && len(data) > diagnosticRecordLimit {
		for _, a := range s.Attempts {
			a.ErrorContext = ""
			a.FailureFragment = a.FailureFragment[:min(len(a.FailureFragment), 2048)]
			a.FailureDetail = a.FailureDetail[:min(len(a.FailureDetail), 512)]
			a.Truncated = true
		}
		data, err = common.Marshal(s)
	}
	s.mu.Unlock()
	if err != nil {
		return
	}
	if len(data) > diagnosticRecordLimit {
		logger.LogWarn(c, "relay diagnostic evidence omitted: record limit request_id=%s", s.RequestID)
		return
	}
	if err = queueRelayEvidence(s.RequestID, data); err != nil {
		logger.LogWarn(c, "relay diagnostic evidence unavailable request_id=%s reason=%s", s.RequestID, err.Error())
		return
	}
	logger.LogWarn(c, "relay diagnostic evidence captured request_id=%s node=%s retention_hours=24", s.RequestID, s.Node)
}

func relayEvidencePath(requestID string) (string, error) {
	if len(requestID) == 0 || len(requestID) > 128 || !relayIdentifierPattern.MatchString(requestID) || strings.ContainsAny(requestID, "/:") {
		return "", errors.New("invalid_request_id")
	}
	dir := os.Getenv("RELAY_DIAGNOSTICS_DIR")
	if dir == "" {
		return "", errors.New("capture_directory_not_configured")
	}
	return filepath.Join(dir, "relay-"+requestID+".json"), nil
}

func ensureRelayEvidenceDirectory(dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return errors.New("capture_directory_unavailable")
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
		return errors.New("capture_directory_requires_private_permissions")
	}
	return nil
}

func queueRelayEvidence(id string, data []byte) error {
	path, err := relayEvidencePath(id)
	if err != nil {
		return err
	}
	if len(data) > diagnosticRecordLimit {
		return errors.New("evidence_record_limit")
	}
	for {
		previous := diagnosticQueueBytes.Load()
		if previous+int64(len(data)) > diagnosticQueueBudget {
			diagnosticRejected.Add(1)
			return errors.New("evidence_queue_full")
		}
		if diagnosticQueueBytes.CompareAndSwap(previous, previous+int64(len(data))) {
			break
		}
	}
	diagnosticQueueOnce.Do(func() { go runRelayEvidenceWriter() })
	job := relayEvidenceJob{Dir: filepath.Dir(path), ID: id, Data: data, Done: make(chan error, 1), Created: time.Now().UnixMilli()}
	select {
	case diagnosticQueue <- job:
	default:
		diagnosticQueueBytes.Add(-int64(len(data)))
		diagnosticRejected.Add(1)
		return errors.New("evidence_queue_full")
	}
	// Group commit is performed by the worker, never under a request-held global
	// lock. A successful return means this evidence has been durably committed.
	select {
	case err := <-job.Done:
		return err
	case <-time.After(2 * time.Second):
		return errors.New("evidence_commit_pending")
	}
}

func runRelayEvidenceWriter() {
	var carry *relayEvidenceJob
	for {
		var first relayEvidenceJob
		if carry != nil {
			first = *carry
			carry = nil
		} else {
			first = <-diagnosticQueue
		}
		jobs := []relayEvidenceJob{first}
		size := len(first.Data)
		timer := time.NewTimer(time.Millisecond)
	collect:
		for len(jobs) < 64 {
			select {
			case next := <-diagnosticQueue:
				if size+len(next.Data) > diagnosticRecordLimit {
					carry = &next
					break collect
				}
				jobs = append(jobs, next)
				size += len(next.Data)
			case <-timer.C:
				break collect
			}
		}
		timer.Stop()
		groups := make(map[string][]relayEvidenceJob)
		for _, job := range jobs {
			groups[job.Dir] = append(groups[job.Dir], job)
		}
		for dir, group := range groups {
			results := commitRelayEvidenceBatch(dir, group)
			for i, job := range group {
				if results[i] == nil {
					diagnosticWritten.Add(1)
				} else {
					diagnosticRejected.Add(1)
				}
				job.Done <- results[i]
				diagnosticQueueBytes.Add(-int64(len(job.Data)))
			}
		}
	}
}

func writeRelayEvidence(id string, data []byte) error {
	path, err := relayEvidencePath(id)
	if err != nil {
		return err
	}
	return commitRelayEvidenceBatch(filepath.Dir(path), []relayEvidenceJob{{ID: id, Data: data}})[0]
}

// The metadata index is an acceleration structure, not the source of durability.
// Each immutable segment contains its own complete header and bodies, allowing a
// fresh replica to recover an acknowledged write even if an index update was lost.
func withRelayEvidenceIndex(dir string, fn func(*relayEvidenceIndex, *os.File) error) error {
	if err := ensureRelayEvidenceDirectory(dir); err != nil {
		return err
	}
	diagnosticStoreLock.Lock()
	defer diagnosticStoreLock.Unlock()
	lockPath := filepath.Join(dir, ".evidence.lock")
	if info, err := os.Lstat(lockPath); err == nil && !info.Mode().IsRegular() {
		return errors.New("evidence_lock_invalid")
	}
	lock, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return errors.New("evidence_lock_unavailable")
	}
	defer lock.Close()
	if err = common.LockFileExclusive(lock, time.Second); err != nil {
		return errors.New("evidence_lock_unavailable")
	}
	defer common.UnlockFile(lock)
	journalPath := filepath.Join(dir, ".evidence-index.jsonl")
	index := diagnosticIndexCache[dir]
	if index == nil {
		index, err = scanRelayEvidenceSegments(dir)
		if err != nil {
			return err
		}
		if err = writeRelayEvidenceIndexSnapshot(journalPath, index); err != nil {
			return err
		}
		diagnosticIndexCache[dir] = index
	}
	if info, e := os.Lstat(journalPath); e == nil && !info.Mode().IsRegular() {
		return errors.New("evidence_index_invalid")
	}
	journal, err := os.OpenFile(journalPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return errors.New("evidence_index_unavailable")
	}
	defer journal.Close()
	info, err := journal.Stat()
	if err != nil {
		return err
	}
	if index.Info != nil && !os.SameFile(index.Info, info) || index.Offset > info.Size() {
		index = &relayEvidenceIndex{Entries: make(map[string]relayEvidenceEntry), Segments: make(map[string]relayEvidenceSegment)}
		diagnosticIndexCache[dir] = index
	}
	if _, err = journal.Seek(index.Offset, io.SeekStart); err != nil {
		return err
	}
	scanner := bufio.NewScanner(journal)
	for scanner.Scan() {
		var record relayEvidenceEntry
		if common.Unmarshal(scanner.Bytes(), &record) != nil || !validRelayEvidenceFileName(record.Name) {
			return errors.New("evidence_index_invalid")
		}
		applyRelayEvidenceIndex(index, record)
		index.Offset += int64(len(scanner.Bytes()) + 1)
	}
	if err = scanner.Err(); err != nil {
		return err
	}
	index.Info = info
	if err = fn(index, journal); err != nil {
		return err
	}
	if index.Offset > 4<<20 {
		return writeRelayEvidenceIndexSnapshot(journalPath, index)
	}
	return nil
}

func validRelayEvidenceFileName(name string) bool {
	return strings.HasPrefix(name, "relay-") && strings.HasSuffix(name, ".json") && !strings.ContainsAny(name, "/\\:")
}
func validRelayEvidenceSegmentName(name string) bool {
	return strings.HasPrefix(name, ".evidence-segment-") && strings.HasSuffix(name, ".wal") && !strings.ContainsAny(name, "/\\:")
}

func applyRelayEvidenceIndex(index *relayEvidenceIndex, record relayEvidenceEntry) {
	old, exists := index.Entries[record.Name]
	if exists && old.Segment == "" {
		index.TotalBytes -= old.Size
	}
	if record.Size < 0 {
		delete(index.Entries, record.Name)
		if exists && old.Segment != "" {
			if _, present := index.Segments[old.Segment]; !present {
				return
			}
			stillUsed := false
			for _, entry := range index.Entries {
				if entry.Segment == old.Segment {
					stillUsed = true
					break
				}
			}
			if !stillUsed {
				if unit, ok := index.Segments[old.Segment]; ok {
					index.TotalBytes -= unit.Size
				}
				delete(index.Segments, old.Segment)
			}
		}
		return
	}
	index.Entries[record.Name] = record
	expiry := record.Created + diagnosticRetention.Milliseconds()
	if index.NextExpiry == 0 || expiry < index.NextExpiry {
		index.NextExpiry = expiry
	}
	if record.Segment == "" {
		index.TotalBytes += record.Size
		return
	}
	if _, known := index.Segments[record.Segment]; !known {
		index.TotalBytes += record.SegmentSize
	}
	index.Segments[record.Segment] = relayEvidenceSegment{Size: record.SegmentSize, Created: record.Created}
}

func scanRelayEvidenceSegments(dir string) (*relayEvidenceIndex, error) {
	index := &relayEvidenceIndex{Entries: make(map[string]relayEvidenceEntry), Segments: make(map[string]relayEvidenceSegment)}
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, errors.New("evidence_directory_read_failed")
	}
	for _, file := range files {
		if !file.Type().IsRegular() {
			continue
		}
		if strings.HasPrefix(file.Name(), ".evidence-write-") {
			if err := os.Remove(filepath.Join(dir, file.Name())); err != nil {
				return nil, errors.New("evidence_orphan_cleanup_failed")
			}
			continue
		}
		info, e := file.Info()
		if e != nil {
			return nil, e
		}
		if validRelayEvidenceFileName(file.Name()) {
			applyRelayEvidenceIndex(index, relayEvidenceEntry{Name: file.Name(), Size: info.Size(), Created: info.ModTime().UnixMilli()})
			continue
		}
		if !validRelayEvidenceSegmentName(file.Name()) {
			continue
		}
		handle, e := os.Open(filepath.Join(dir, file.Name()))
		if e != nil {
			return nil, e
		}
		records, headerSize, e := readRelayEvidenceSegmentHeader(handle)
		handle.Close()
		if e != nil {
			return nil, e
		}
		for _, record := range records {
			if record.Offset < 0 || record.Size < 0 || headerSize+record.Offset+record.Size > info.Size() {
				return nil, errors.New("evidence_segment_invalid")
			}
			record.Segment = file.Name()
			record.SegmentSize = info.Size()
			applyRelayEvidenceIndex(index, record)
		}
	}
	return index, nil
}

func readRelayEvidenceSegmentHeader(file *os.File) ([]relayEvidenceEntry, int64, error) {
	var prefix [4]byte
	if _, err := file.ReadAt(prefix[:], 0); err != nil {
		return nil, 0, errors.New("evidence_segment_invalid")
	}
	length := binary.BigEndian.Uint32(prefix[:])
	if length == 0 || length > 64<<10 {
		return nil, 0, errors.New("evidence_segment_invalid")
	}
	data := make([]byte, length)
	if _, err := file.ReadAt(data, 4); err != nil {
		return nil, 0, errors.New("evidence_segment_invalid")
	}
	var records []relayEvidenceEntry
	if common.Unmarshal(data, &records) != nil || len(records) > 64 {
		return nil, 0, errors.New("evidence_segment_invalid")
	}
	for _, record := range records {
		if !validRelayEvidenceFileName(record.Name) {
			return nil, 0, errors.New("evidence_segment_invalid")
		}
	}
	return records, int64(length) + 4, nil
}

func appendRelayEvidenceIndex(index *relayEvidenceIndex, journal *os.File, record relayEvidenceEntry) error {
	line, err := common.Marshal(record)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	n, err := journal.Write(line)
	if err != nil {
		return errors.New("evidence_index_write_failed")
	}
	index.Offset += int64(n)
	applyRelayEvidenceIndex(index, record)
	return nil
}

func writeRelayEvidenceIndexSnapshot(path string, index *relayEvidenceIndex) error {
	var data bytes.Buffer
	for _, entry := range index.Entries {
		line, err := common.Marshal(entry)
		if err != nil {
			return err
		}
		data.Write(line)
		data.WriteByte('\n')
	}
	if err := atomicRelayEvidenceWrite(path, data.Bytes(), false); err != nil {
		return err
	}
	index.Offset = int64(data.Len())
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	index.Info = info
	return nil
}

func evictRelayEvidence(dir string, index *relayEvidenceIndex, journal *os.File, reserve int64, extra int) error {
	if index.TotalBytes+reserve <= diagnosticDataBudget && len(index.Entries)+extra <= 4096 && (index.NextExpiry == 0 || time.Now().UnixMilli() < index.NextExpiry) {
		return nil
	}
	// Sort storage units once: a batch may evict many expired legacy files.
	// Repeatedly finding the oldest unit or scanning all entries per legacy
	// deletion makes a full store quadratic at the retention/capacity boundary.
	type storageUnit struct {
		Name string
		relayEvidenceSegment
	}
	units := make([]storageUnit, 0, len(index.Segments)+len(index.Entries))
	for name, unit := range index.Segments {
		units = append(units, storageUnit{Name: name, relayEvidenceSegment: unit})
	}
	for name, entry := range index.Entries {
		if entry.Segment == "" {
			units = append(units, storageUnit{Name: name, relayEvidenceSegment: relayEvidenceSegment{Size: entry.Size, Created: entry.Created}})
		}
	}
	slices.SortFunc(units, func(a, b storageUnit) int {
		if order := cmp.Compare(a.Created, b.Created); order != 0 {
			return order
		}
		return cmp.Compare(a.Name, b.Name)
	})
	now := time.Now().UnixMilli()
	index.NextExpiry = 0
	for _, unit := range units {
		expiry := unit.Created + diagnosticRetention.Milliseconds()
		if expiry > now && index.TotalBytes+reserve <= diagnosticDataBudget && len(index.Entries)+extra <= 4096 {
			index.NextExpiry = expiry
			return nil
		}
		if err := removeRelayEvidenceUnit(dir, index, journal, unit.Name); err != nil {
			return err
		}
	}
	if index.TotalBytes+reserve > diagnosticDataBudget || len(index.Entries)+extra > 4096 {
		return errors.New("evidence_disk_budget_exhausted")
	}
	return nil
}

func removeRelayEvidenceUnit(dir string, index *relayEvidenceIndex, journal *os.File, name string) error {
	if err := os.Remove(filepath.Join(dir, name)); err != nil && !os.IsNotExist(err) {
		return errors.New("evidence_eviction_failed")
	}
	if entry, ok := index.Entries[name]; ok && entry.Segment == "" {
		return appendRelayEvidenceIndex(index, journal, relayEvidenceEntry{Name: name, Size: -1})
	}
	if unit, ok := index.Segments[name]; ok {
		index.TotalBytes -= unit.Size
	}
	delete(index.Segments, name)
	for id, entry := range index.Entries {
		if entry.Name == name || entry.Segment == name {
			if err := appendRelayEvidenceIndex(index, journal, relayEvidenceEntry{Name: id, Size: -1}); err != nil {
				return err
			}
		}
	}
	return nil
}

func atomicRelayEvidenceWrite(path string, data []byte, durable bool) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".evidence-write-")
	if err != nil {
		return errors.New("evidence_file_unavailable")
	}
	temporary := file.Name()
	defer os.Remove(temporary)
	if err = file.Chmod(0600); err != nil {
		file.Close()
		return err
	}
	if _, err = file.Write(data); err != nil {
		file.Close()
		return errors.New("evidence_write_failed")
	}
	if durable {
		if err = file.Sync(); err != nil {
			file.Close()
			return errors.New("evidence_sync_failed")
		}
	}
	if err = file.Close(); err != nil {
		return errors.New("evidence_write_failed")
	}
	if err = os.Rename(temporary, path); err != nil {
		return errors.New("evidence_commit_failed")
	}
	return nil
}

func commitRelayEvidenceBatch(dir string, jobs []relayEvidenceJob) []error {
	results := make([]error, len(jobs))
	err := withRelayEvidenceIndex(dir, func(index *relayEvidenceIndex, journal *os.File) error {
		records := make([]relayEvidenceEntry, 0, len(jobs))
		seen := make(map[string]bool, len(jobs))
		accepted := make([]int, 0, len(jobs))
		var bodies bytes.Buffer
		for i, job := range jobs {
			name := "relay-" + job.ID + ".json"
			if len(job.Data) > diagnosticRecordLimit || !validRelayEvidenceFileName(name) {
				results[i] = errors.New("invalid_evidence_record")
				continue
			}
			if _, exists := index.Entries[name]; exists || seen[name] {
				results[i] = errors.New("evidence_already_exists")
				continue
			}
			seen[name] = true
			created := job.Created
			if created == 0 {
				created = time.Now().UnixMilli()
			}
			digest := sha256.Sum256(job.Data)
			records = append(records, relayEvidenceEntry{Name: name, SHA256: hex.EncodeToString(digest[:]), Size: int64(len(job.Data)), Created: created, Offset: int64(bodies.Len())})
			accepted = append(accepted, i)
			bodies.Write(job.Data)
		}
		if len(records) == 0 {
			return nil
		}
		header, e := common.Marshal(records)
		if e != nil {
			return e
		}
		var segment bytes.Buffer
		var prefix [4]byte
		binary.BigEndian.PutUint32(prefix[:], uint32(len(header)))
		segment.Write(prefix[:])
		segment.Write(header)
		segment.Write(bodies.Bytes())
		if e = evictRelayEvidence(dir, index, journal, int64(segment.Len()), len(records)); e != nil {
			return e
		}
		name := ".evidence-segment-" + common.NewRequestId() + ".wal"
		if e = atomicRelayEvidenceWrite(filepath.Join(dir, name), segment.Bytes(), true); e != nil {
			return e
		}
		// One file fsync and one directory fsync commit every body in this batch.
		directory, e := os.Open(dir)
		if e != nil {
			return e
		}
		e = directory.Sync()
		directory.Close()
		if e != nil {
			return errors.New("evidence_directory_sync_failed")
		}
		for k, record := range records {
			record.Segment = name
			record.SegmentSize = int64(segment.Len())
			if e = appendRelayEvidenceIndex(index, journal, record); e != nil {
				results[accepted[k]] = e
				return e
			}
		}
		return nil
	})
	if err != nil {
		diagnosticStoreLock.Lock()
		delete(diagnosticIndexCache, dir)
		diagnosticStoreLock.Unlock()
		for i := range results {
			if results[i] == nil {
				results[i] = err
			}
		}
	}
	return results
}

func pruneRelayEvidence(dir string, reserve int64) error {
	return withRelayEvidenceIndex(dir, func(index *relayEvidenceIndex, journal *os.File) error {
		return evictRelayEvidence(dir, index, journal, reserve, 0)
	})
}
func sweepRelayEvidence(dir string) {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for range ticker.C {
		_ = pruneRelayEvidence(dir, 0)
	}
}

func lookupRelayEvidenceEntry(dir, name string) (relayEvidenceEntry, error) {
	value, found := diagnosticReadIndexes.Load(dir)
	if !found {
		value, _ = diagnosticReadIndexes.LoadOrStore(dir, &relayEvidenceReadIndex{Entries: make(map[string]relayEvidenceEntry)})
	}
	cache := value.(*relayEvidenceReadIndex)
	cache.mu.Lock()
	defer cache.mu.Unlock()
	journal, err := os.Open(filepath.Join(dir, ".evidence-index.jsonl"))
	if err != nil {
		if os.IsNotExist(err) {
			return relayEvidenceEntry{}, errors.New("not_captured_pending_expired_or_evicted")
		}
		return relayEvidenceEntry{}, errors.New("evidence_index_unavailable")
	}
	defer journal.Close()
	info, err := journal.Stat()
	if err != nil {
		return relayEvidenceEntry{}, err
	}
	if cache.Info == nil || !os.SameFile(cache.Info, info) || cache.Offset > info.Size() {
		cache.Entries = make(map[string]relayEvidenceEntry)
		cache.Offset = 0
	}
	if cache.Offset != info.Size() {
		if _, err = journal.Seek(cache.Offset, io.SeekStart); err != nil {
			return relayEvidenceEntry{}, err
		}
		reader := bufio.NewReader(journal)
		for {
			line, e := reader.ReadBytes('\n')
			if e == io.EOF {
				break
			}
			if e != nil {
				return relayEvidenceEntry{}, e
			}
			var entry relayEvidenceEntry
			if common.Unmarshal(line, &entry) != nil {
				return relayEvidenceEntry{}, errors.New("evidence_index_invalid")
			}
			if entry.Size < 0 {
				delete(cache.Entries, entry.Name)
			} else {
				cache.Entries[entry.Name] = entry
			}
			cache.Offset += int64(len(line))
		}
	}
	cache.Info = info
	entry, ok := cache.Entries[name]
	if !ok {
		return relayEvidenceEntry{}, errors.New("not_captured_pending_expired_or_evicted")
	}
	return entry, nil
}

// ReadRelayEvidence reads either a legacy file or an indexed immutable segment.
// It never takes the writer's cross-process lock or waits for filesystem fsync.
func ReadRelayEvidence(requestID string) ([]byte, error) {
	path, err := relayEvidencePath(requestID)
	if err != nil {
		return nil, err
	}
	info, statErr := os.Lstat(path)
	if statErr == nil {
		if !info.Mode().IsRegular() || info.Size() > diagnosticRecordLimit || info.Mode().Perm()&0077 != 0 {
			return nil, errors.New("invalid_evidence_file")
		}
		if time.Since(info.ModTime()) >= diagnosticRetention {
			return nil, errors.New("evidence_expired")
		}
		file, e := os.Open(path)
		if e != nil {
			return nil, errors.New("evidence_read_failed")
		}
		defer file.Close()
		opened, e := file.Stat()
		if e != nil || !os.SameFile(info, opened) {
			return nil, errors.New("evidence_changed_during_read")
		}
		data, e := io.ReadAll(io.LimitReader(file, diagnosticRecordLimit+1))
		if e != nil || len(data) > diagnosticRecordLimit {
			return nil, errors.New("invalid_evidence_file")
		}
		return data, nil
	}
	if !os.IsNotExist(statErr) {
		return nil, errors.New("evidence_read_failed")
	}
	entry, err := lookupRelayEvidenceEntry(filepath.Dir(path), filepath.Base(path))
	if err != nil {
		return nil, err
	}
	if time.Since(time.UnixMilli(entry.Created)) >= diagnosticRetention {
		return nil, errors.New("evidence_expired")
	}
	if entry.Size < 0 || entry.Size > diagnosticRecordLimit || !validRelayEvidenceSegmentName(entry.Segment) {
		return nil, errors.New("invalid_evidence_file")
	}
	segmentPath := filepath.Join(filepath.Dir(path), entry.Segment)
	segmentInfo, err := os.Lstat(segmentPath)
	if err != nil || !segmentInfo.Mode().IsRegular() || segmentInfo.Mode().Perm()&0077 != 0 {
		return nil, errors.New("evidence_segment_unavailable")
	}
	file, err := os.Open(segmentPath)
	if err != nil {
		return nil, errors.New("evidence_segment_unavailable")
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !os.SameFile(segmentInfo, opened) {
		return nil, errors.New("evidence_changed_during_read")
	}
	var prefix [4]byte
	if _, err = file.ReadAt(prefix[:], 0); err != nil {
		return nil, errors.New("evidence_segment_invalid")
	}
	headerSize := int64(binary.BigEndian.Uint32(prefix[:])) + 4
	if headerSize > 64<<10 || entry.Offset < 0 || headerSize+entry.Offset+entry.Size > opened.Size() {
		return nil, errors.New("evidence_segment_invalid")
	}
	data := make([]byte, entry.Size)
	if _, err = file.ReadAt(data, headerSize+entry.Offset); err != nil {
		return nil, errors.New("evidence_read_failed")
	}
	if entry.SHA256 != "" {
		digest := sha256.Sum256(data)
		if hex.EncodeToString(digest[:]) != entry.SHA256 {
			return nil, errors.New("evidence_integrity_failed")
		}
	}
	return data, nil
}
