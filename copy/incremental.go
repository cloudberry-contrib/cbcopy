package copy

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/apache/cloudberry-go-libs/gplog"
	"github.com/apache/cloudberry-go-libs/operating"
	"github.com/cloudberry-contrib/cbcopy/internal/dbconn"
	"github.com/cloudberry-contrib/cbcopy/option"
	"github.com/cloudberry-contrib/cbcopy/utils"
)

/*
Incremental copy (--incremental)

The goal is the same as the "--increment" mode of cbtransfer: when the same
source database is copied to the same destination database repeatedly (e.g.
during a migration, before the final cut-over), only tables whose data has
changed since the last successful copy are copied again. A changed table is
always copied in full (TRUNCATE + COPY); unchanged tables are skipped.

Change detection works per (source table, destination table) pair and uses a
"signature" of the source table captured BEFORE the data copy starts:

  * heap tables: the relfilenode plus size and mtime of every data file of the
    relation on every primary segment. A CHECKPOINT is issued first so that
    dirty buffers of committed changes reach the data files. Because file
    mtimes only have a resolution of one second, a signature that contains a
    file modified in the same second as the capture is considered unstable and
    is not trusted. Tables that are locked by a concurrent writer at capture
    time are also considered unstable.
  * append-optimized tables (row and column oriented): the relfilenode, the
    sum of modcount of all segment files (taken from the segments on GPDB 7+ /
    Cloudberry, where the coordinator no longer keeps AO segment metadata) and
    the time of the last CREATE/ALTER/TRUNCATE operation.
  * anything else (other table access methods, unsupported versions, query
    failures): no signature, which means "always copy".

The state of the last successful copy is kept in a local file per source and
destination database pair. Besides the source signature it also stores the
relfilenode and a "destination signature" of the destination table right
after the copy, so that a destination table that was changed in the meantime
is copied again (see incremental_dest.go):

  * truncated or recreated tables: detected by the relfilenode;
  * append-optimized tables: any INSERT/UPDATE/DELETE, detected by modcount;
  * heap tables: only changes that grow the table, detected by its size.
*/

const (
	incrementalStateVersion   = 1
	incrementalHeapBatchSize  = 200
	incrementalAOBatchSize    = 100
	defaultRelSegmentSizeByte = int64(1024 * 1024 * 1024)

	storageHeap     = "heap"
	storageAORow    = "ao_row"
	storageAOColumn = "ao_column"
)

// incrementalStateEntry is one line of the incremental state file.
type incrementalStateEntry struct {
	Version         int    `json:"v"`
	SrcTable        string `json:"src"`
	DestTable       string `json:"dest"`
	SrcSignature    string `json:"sig"`
	DestRelfilenode string `json:"dest_relfilenode"`
	DestSignature   string `json:"dest_sig"`
	CopiedAt        string `json:"copied_at"`
	// Deleted marks a record that removes the pair from the state
	Deleted bool `json:"deleted,omitempty"`
}

func incrementalKey(srcFQN, destFQN string) string {
	return srcFQN + "\x00" + destFQN
}

// IncrementalState is the on-disk record of the last successful copy of each
// table pair. New records are appended to the file as soon as a table has been
// copied, so that the progress survives an interrupted run; the file is
// compacted when the state is closed.
type IncrementalState struct {
	mu      sync.Mutex
	path    string
	entries map[string]incrementalStateEntry
	appendF *os.File
	// lockF holds an exclusive flock on "<path>.lock" while the state is
	// open, so that concurrent runs can't overwrite each other's records.
	lockF *os.File
}

// lockIncrementalState takes an exclusive, non-blocking lock on the lock file
// of the state file at path.
func lockIncrementalState(path string) (*os.File, error) {
	lockPath := path + ".lock"
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open lock file %s: %v", lockPath, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if err == syscall.EWOULDBLOCK {
			return nil, fmt.Errorf("incremental state file %s is in use by another cbcopy process (lock file %s), "+
				"concurrent incremental copies of the same source and destination databases are not supported", path, lockPath)
		}
		return nil, fmt.Errorf("failed to lock %s: %v", lockPath, err)
	}
	return f, nil
}

func unlockIncrementalState(f *os.File) {
	if f == nil {
		return
	}
	syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	f.Close()
}

// ensureTrailingNewline appends a newline to a non-empty file that doesn't
// end with one (e.g. the last record was only partially written because the
// process was killed). Otherwise the next appended record would be glued to
// the partial line and be lost as well.
func ensureTrailingNewline(path string, appendF *os.File) error {
	info, err := appendF.Stat()
	if err != nil {
		return err
	}
	if info.Size() == 0 {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	last := make([]byte, 1)
	if _, err := f.ReadAt(last, info.Size()-1); err != nil {
		return err
	}
	if last[0] == '\n' {
		return nil
	}
	_, err = appendF.Write([]byte{'\n'})
	return err
}

// OpenIncrementalState locks and loads the state file at path (a missing file
// means an empty state) and opens it for appending. The lock is held until
// Close is called.
func OpenIncrementalState(path string) (s *IncrementalState, err error) {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return nil, fmt.Errorf("failed to create directory of incremental state file %s: %v", path, err)
	}

	lockF, err := lockIncrementalState(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			unlockIncrementalState(lockF)
		}
	}()

	s = &IncrementalState{
		path:    path,
		entries: make(map[string]incrementalStateEntry),
		lockF:   lockF,
	}

	f, err := os.Open(path)
	if err == nil {
		scanner := bufio.NewScanner(f)
		scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
		lineNo := 0
		for scanner.Scan() {
			lineNo++
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			var e incrementalStateEntry
			if jerr := json.Unmarshal([]byte(line), &e); jerr != nil || e.SrcTable == "" || e.DestTable == "" {
				// A partially written last line (e.g. the process was killed)
				// only loses that single record, which means the table will be
				// copied again.
				gplog.Warn("Ignoring malformed line %d in incremental state file %s", lineNo, path)
				continue
			}
			// later lines override earlier ones
			if e.Deleted {
				delete(s.entries, incrementalKey(e.SrcTable, e.DestTable))
				continue
			}
			s.entries[incrementalKey(e.SrcTable, e.DestTable)] = e
		}
		serr := scanner.Err()
		f.Close()
		if serr != nil {
			return nil, fmt.Errorf("failed to read incremental state file %s: %v", path, serr)
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("failed to open incremental state file %s: %v", path, err)
	}

	s.appendF, err = os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open incremental state file %s for writing: %v", path, err)
	}
	if err = ensureTrailingNewline(path, s.appendF); err != nil {
		s.appendF.Close()
		return nil, fmt.Errorf("failed to repair incremental state file %s: %v", path, err)
	}

	return s, nil
}

// Get returns the recorded entry of a table pair.
func (s *IncrementalState) Get(srcFQN, destFQN string) (incrementalStateEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.entries[incrementalKey(srcFQN, destFQN)]
	return e, ok
}

// Len returns the number of recorded table pairs.
func (s *IncrementalState) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

// Entries returns a copy of all recorded entries, sorted by source and
// destination table.
func (s *IncrementalState) Entries() []incrementalStateEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]incrementalStateEntry, 0, len(s.entries))
	for _, e := range s.entries {
		result = append(result, e)
	}
	sort.Slice(result, func(i, j int) bool {
		return incrementalKey(result[i].SrcTable, result[i].DestTable) < incrementalKey(result[j].SrcTable, result[j].DestTable)
	})
	return result
}

// Record stores the entry and appends it to the state file.
func (s *IncrementalState) Record(e incrementalStateEntry) error {
	e.Version = incrementalStateVersion
	e.Deleted = false
	if e.CopiedAt == "" {
		e.CopiedAt = time.Now().Format(time.RFC3339)
	}
	return s.write(e)
}

// Delete removes the record of a table pair and appends a deletion record to
// the state file.
func (s *IncrementalState) Delete(srcFQN, destFQN string) error {
	return s.write(incrementalStateEntry{
		Version:   incrementalStateVersion,
		SrcTable:  srcFQN,
		DestTable: destFQN,
		CopiedAt:  time.Now().Format(time.RFC3339),
		Deleted:   true,
	})
}

func (s *IncrementalState) write(e incrementalStateEntry) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if e.Deleted {
		delete(s.entries, incrementalKey(e.SrcTable, e.DestTable))
	} else {
		s.entries[incrementalKey(e.SrcTable, e.DestTable)] = e
	}
	if s.appendF == nil {
		return fmt.Errorf("incremental state file %s is closed", s.path)
	}
	_, err = s.appendF.Write(append(data, '\n'))
	return err
}

// Close compacts the state file (one line per table pair), closes it and
// releases the lock.
func (s *IncrementalState) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.appendF == nil {
		return nil
	}
	defer func() {
		unlockIncrementalState(s.lockF)
		s.lockF = nil
	}()
	if err := s.appendF.Close(); err != nil {
		return err
	}
	s.appendF = nil

	keys := make([]string, 0, len(s.entries))
	for k := range s.entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	for _, k := range keys {
		data, err := json.Marshal(s.entries[k])
		if err != nil {
			f.Close()
			return err
		}
		w.Write(data)
		w.WriteByte('\n')
	}
	if err := w.Flush(); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

var unsafeFileChars = regexp.MustCompile(`[^A-Za-z0-9._-]`)

// IncrementalStateFilePath returns the state file path of a pair of
// source/destination databases.
func IncrementalStateFilePath(dir, srcHost string, srcPort int, srcDb, destHost string, destPort int, destDb string) string {
	if dir == "" {
		currentUser, _ := operating.System.CurrentUser()
		dir = filepath.Join(currentUser.HomeDir, "gpAdminLogs")
	}
	name := fmt.Sprintf("cbcopy_incremental_%s_%d_%s_to_%s_%d_%s.state",
		srcHost, srcPort, srcDb, destHost, destPort, destDb)
	return filepath.Join(dir, unsafeFileChars.ReplaceAllString(name, "_"))
}

// relationInfo describes a source table as seen on the coordinator.
type relationInfo struct {
	Schema      string
	Name        string
	Oid         int64
	Relkind     string
	Relfilenode int64
	Storage     string
	SegTable    string
	LastDDL     string
	Persistence string
}

// heapSegmentStat is the per-segment file information of a heap table.
type heapSegmentStat struct {
	// ExecSeg is the content id of the segment that evaluated the row; it
	// must be equal to SegId, see collectHeapSignatures.
	ExecSeg     int
	Oid         int64
	SegId       int
	Relfilenode int64
	Size        int64
	// Files is a comma separated list of "<exec seg>:<file no>@<mtime>"
	Files  string
	NowSec int64
}

type aoStat struct {
	Oid      int64
	Modcount int64
}

// detectStatus tells why a source table has no change signature. Tables
// without a signature are always copied.
type detectStatus int

const (
	// the storage type, persistence or database version doesn't support
	// change detection
	detectUnsupported detectStatus = iota + 1
	// the table was written by another session while the signature was
	// captured
	detectBusy
	// the signature couldn't be captured because of an error
	detectFailed
)

// sourceSignatures is the result of collectSourceSignatures.
type sourceSignatures struct {
	// table FQN -> signature
	sigs map[string]string
	// table FQN -> reason why the table has no signature
	undetected map[string]detectStatus
	// FQNs of all tables of the source database, nil if unknown
	existing map[string]bool
}

func newSourceSignatures() *sourceSignatures {
	return &sourceSignatures{
		sigs:       make(map[string]string),
		undetected: make(map[string]detectStatus),
	}
}

func (s *sourceSignatures) set(fqn, sig string) {
	s.sigs[fqn] = sig
	delete(s.undetected, fqn)
}

func (s *sourceSignatures) fail(fqn string, status detectStatus) {
	delete(s.sigs, fqn)
	s.undetected[fqn] = status
}

// byStatus returns the sorted FQNs of the tables without signature that have
// the given status.
func (s *sourceSignatures) byStatus(status detectStatus) []string {
	result := make([]string, 0)
	for fqn, st := range s.undetected {
		if st == status {
			result = append(result, fqn)
		}
	}
	sort.Strings(result)
	return result
}

// IncrementalTracker decides which table pairs have to be copied in an
// incremental run and records the pairs that have been copied successfully.
type IncrementalTracker struct {
	state *IncrementalState

	// source table FQN -> signature captured before the copy ("" = unknown)
	srcSignatures map[string]string
	// FQNs of all tables of the source database, nil if unknown
	srcExisting map[string]bool
	// destination table FQN -> relfilenode at the start of the run
	destRelfilenodes map[string]string
	// destination table FQN -> destination signature at the start of the run
	destSignatures map[string]string
	// destination tables whose signature couldn't be captured
	destFailed []string
	// FQNs of all tables of the destination database, nil if unknown
	destExisting map[string]bool
	// sequences whose values are synchronized after the data copy
	sequences []sequencePair

	unchanged []string
	// pairs copied again because the destination table was changed
	destChanged []string
}

// NewIncrementalTracker captures the signatures of the source tables and the
// relfilenodes of the destination tables. With strict set, it returns an
// error if the signature of any table couldn't be captured because of an
// error (the tracker is returned anyway).
func NewIncrementalTracker(state *IncrementalState, srcConn, destConn *dbconn.DBConn,
	srcTables, destTables []option.Table, strict bool) (*IncrementalTracker, error) {
	t := &IncrementalTracker{
		state:            state,
		srcSignatures:    make(map[string]string),
		destRelfilenodes: make(map[string]string),
		destSignatures:   make(map[string]string),
	}

	if len(srcTables) == 0 {
		return t, nil
	}

	gplog.Info("[incremental] Collecting change signatures of %v source tables in database \"%v\"...",
		len(srcTables), srcConn.DBName)
	start := time.Now()
	sigs := collectSourceSignatures(srcConn, srcTables)
	t.srcSignatures = sigs.sigs
	t.srcExisting = sigs.existing
	t.collectDestState(destConn, destTables)
	gplog.Info("[incremental] Finished collecting change signatures, elapsed time: %v", time.Since(start))

	return t, reportDetection(sigs, len(srcTables), t.destFailed, strict)
}

// reportDetection logs how many tables have a change signature and why the
// others don't. With strict set, it returns an error if the signature of any
// source or destination table couldn't be captured because of an error.
func reportDetection(sigs *sourceSignatures, total int, destFailed []string, strict bool) error {
	unsupported := sigs.byStatus(detectUnsupported)
	busy := sigs.byStatus(detectBusy)
	failed := sigs.byStatus(detectFailed)

	gplog.Info("[incremental] Change detection: %v of %v tables have a change signature, "+
		"%v tables without change detection support, %v tables written during the capture, %v tables failed; "+
		"tables without a change signature are copied", len(sigs.sigs), total, len(unsupported), len(busy), len(failed))
	if len(busy) > 0 {
		gplog.Verbose("[incremental] Tables written during the capture: %v", strings.Join(busy, ", "))
	}
	if len(failed) > 0 {
		gplog.Warn("[incremental] Failed to capture the change signature of %v tables, they will always be copied "+
			"(see the warnings above, e.g. missing superuser privileges): %v", len(failed), abbreviateList(failed, 20))
	}
	if len(destFailed) > 0 {
		gplog.Warn("[incremental] Failed to capture the change signature of %v destination tables, they will always be copied "+
			"(see the warnings above): %v", len(destFailed), abbreviateList(destFailed, 20))
	}
	if strict && len(failed)+len(destFailed) > 0 {
		return fmt.Errorf("option --%v is specified, but the change signature of %v source and %v destination tables "+
			"could not be captured: %v", option.INCREMENTAL_STRICT, len(failed), len(destFailed),
			abbreviateList(append(append([]string{}, failed...), destFailed...), 20))
	}
	return nil
}

func abbreviateList(items []string, max int) string {
	if len(items) <= max {
		return strings.Join(items, ", ")
	}
	return fmt.Sprintf("%v, ... (%v more)", strings.Join(items[:max], ", "), len(items)-max)
}

// CheckDuplicateDestTables returns an error if several source tables are
// copied into the same destination table. Every copy of a changed table
// truncates its destination table, so in incremental mode a skipped
// (unchanged) source table would silently lose its rows on the destination
// whenever another source table mapped to the same destination changes.
func CheckDuplicateDestTables(src, dst []option.Table) error {
	firstSrc := make(map[string]string, len(dst))
	dups := make([]string, 0)
	for i := range dst {
		srcFQN := src[i].Schema + "." + src[i].Name
		destFQN := dst[i].Schema + "." + dst[i].Name
		if prev, ok := firstSrc[destFQN]; ok {
			dups = append(dups, fmt.Sprintf("\"%v\" and \"%v\" => \"%v\"", prev, srcFQN, destFQN))
			continue
		}
		firstSrc[destFQN] = srcFQN
	}
	if len(dups) > 0 {
		return fmt.Errorf("option --incremental requires every source table to be copied into a different destination table, "+
			"but several source tables are copied into the same destination table: %v", strings.Join(dups, ", "))
	}
	return nil
}

// MissingDestTables returns the pairs ("src => dest") whose destination table
// doesn't exist, e.g. because the source table was created after the table
// definitions were copied. Their copy is bound to fail.
func (t *IncrementalTracker) MissingDestTables(src, dst []option.Table) []string {
	result := make([]string, 0)
	if t.destExisting == nil {
		return result
	}
	for i := range dst {
		destFQN := dst[i].Schema + "." + dst[i].Name
		if !t.destExisting[destFQN] {
			result = append(result, src[i].Schema+"."+src[i].Name+" => "+destFQN)
		}
	}
	return result
}

// CheckOrphans looks for recorded pairs whose source table no longer exists.
// If the destination table doesn't exist either, the record is removed;
// otherwise the pair is returned ("src => dest"), because the destination
// table still contains the data of the last copy.
func (t *IncrementalTracker) CheckOrphans() []string {
	result := make([]string, 0)
	if t.state == nil || t.srcExisting == nil {
		return result
	}
	for _, e := range t.state.Entries() {
		if t.srcExisting[e.SrcTable] {
			continue
		}
		if t.destExisting != nil && !t.destExisting[e.DestTable] {
			gplog.Verbose("[incremental] Tables \"%v\" and \"%v\" no longer exist, removing their record from the state file",
				e.SrcTable, e.DestTable)
			if err := t.state.Delete(e.SrcTable, e.DestTable); err != nil {
				gplog.Warn("[incremental] Failed to remove the record of table \"%v\" from the state file: %v", e.SrcTable, err)
			}
			continue
		}
		result = append(result, e.SrcTable+" => "+e.DestTable)
	}
	return result
}

// Filter drops the unchanged pairs from the parallel src/dest arrays.
func (t *IncrementalTracker) Filter(src, dst []option.Table) ([]option.Table, []option.Table) {
	keptSrc := make([]option.Table, 0, len(src))
	keptDst := make([]option.Table, 0, len(dst))
	for i := range src {
		srcFQN := src[i].Schema + "." + src[i].Name
		destFQN := dst[i].Schema + "." + dst[i].Name
		switch t.compare(srcFQN, destFQN) {
		case pairUnchanged:
			t.unchanged = append(t.unchanged, srcFQN+" => "+destFQN)
			gplog.Debug("[incremental] Table \"%v\" => \"%v\" is unchanged since the last copy, skipped", srcFQN, destFQN)
			continue
		case pairDestChanged:
			t.destChanged = append(t.destChanged, srcFQN+" => "+destFQN)
			gplog.Debug("[incremental] Destination table \"%v\" was changed since the last copy", destFQN)
		}
		keptSrc = append(keptSrc, src[i])
		keptDst = append(keptDst, dst[i])
	}
	return keptSrc, keptDst
}

// DestChanged returns the pairs that are copied again by Filter because their
// destination table was changed since the last copy (while the source table
// was not).
func (t *IncrementalTracker) DestChanged() []string {
	return t.destChanged
}

type pairStatus int

const (
	pairUnchanged pairStatus = iota
	// the source table changed, or there's no reliable information
	pairChanged
	// the source table is unchanged, but the destination table was changed
	pairDestChanged
)

func (t *IncrementalTracker) compare(srcFQN, destFQN string) pairStatus {
	if t.state == nil {
		return pairChanged
	}
	e, ok := t.state.Get(srcFQN, destFQN)
	if !ok {
		return pairChanged
	}
	return comparePair(e, t.srcSignatures[srcFQN], t.destRelfilenodes[destFQN], t.destSignatures[destFQN])
}

// comparePair compares the record of the last copy of a pair with the current
// signatures. Unknown (empty) values are never considered equal.
func comparePair(e incrementalStateEntry, srcSig, destRelfilenode, destSig string) pairStatus {
	if e.SrcSignature == "" || srcSig == "" || e.SrcSignature != srcSig {
		return pairChanged
	}
	if e.DestRelfilenode == "" || destRelfilenode == "" || e.DestSignature == "" || destSig == "" {
		return pairChanged
	}
	if e.DestRelfilenode != destRelfilenode || e.DestSignature != destSig {
		return pairDestChanged
	}
	return pairUnchanged
}

// Unchanged returns the pairs that were skipped by Filter.
func (t *IncrementalTracker) Unchanged() []string {
	return t.unchanged
}

// RecordSuccess records a successfully copied (and committed) table pair. The
// recorded source signature is the one captured before the copy started, so
// that a change during the copy is detected by the next run. The destination
// relfilenode and signature are captured now, after the commit.
func (t *IncrementalTracker) RecordSuccess(destConn *dbconn.DBConn, workerID int, src, dst option.Table) {
	srcFQN := src.Schema + "." + src.Name
	destFQN := dst.Schema + "." + dst.Name

	destRel, destSig, err := captureDestTable(destConn, workerID, destFQN)
	if err != nil {
		gplog.Warn("[Worker %v] [incremental] Failed to capture the state of destination table \"%v\": %v, "+
			"it will be copied again in the next incremental run", workerID, destFQN, err)
	}

	err = t.state.Record(incrementalStateEntry{
		SrcTable:        srcFQN,
		DestTable:       destFQN,
		SrcSignature:    t.srcSignatures[srcFQN],
		DestRelfilenode: destRel,
		DestSignature:   destSig,
	})
	if err != nil {
		gplog.Warn("[Worker %v] [incremental] Failed to record state of table \"%v\": %v", workerID, srcFQN, err)
	}
}

func isGPDBBefore(conn *dbconn.DBConn, version string) bool {
	return conn.Version.IsGPDB() && conn.Version.Before(version)
}

// collectSourceSignatures returns a signature for every table in tables that
// supports change detection, and the reason for every table that has none.
func collectSourceSignatures(conn *dbconn.DBConn, tables []option.Table) *sourceSignatures {
	result := newSourceSignatures()
	wanted := make(map[string]bool, len(tables))
	for _, t := range tables {
		wanted[t.Schema+"."+t.Name] = true
	}

	rels, err := getRelationInfos(conn, "")
	if err != nil {
		gplog.Warn("[incremental] Failed to get table information on source database: %v, all tables will be copied", err)
		for fqn := range wanted {
			result.fail(fqn, detectFailed)
		}
		return result
	}

	result.existing = make(map[string]bool, len(rels))
	heapRels := make([]relationInfo, 0)
	aoRels := make([]relationInfo, 0)
	for _, r := range rels {
		fqn := r.Schema + "." + r.Name
		result.existing[fqn] = true
		if !wanted[fqn] {
			continue
		}
		switch {
		case r.Relkind != "r":
			result.fail(fqn, detectUnsupported)
			gplog.Verbose("[incremental] Relation \"%v\" is not a regular table, change detection is not supported, it will always be copied", fqn)
		case r.Storage == storageHeap && r.Persistence != "p":
			// CHECKPOINT doesn't flush buffers of unlogged tables, so the
			// mtime of their files can't be used to detect changes.
			result.fail(fqn, detectUnsupported)
			gplog.Verbose("[incremental] Table \"%v\" is not a permanent table, change detection is not supported, it will always be copied", fqn)
		case r.Storage == storageHeap:
			heapRels = append(heapRels, r)
		case r.Storage == storageAORow || r.Storage == storageAOColumn:
			aoRels = append(aoRels, r)
		default:
			result.fail(fqn, detectUnsupported)
			gplog.Verbose("[incremental] Table \"%v\" uses storage \"%v\", change detection is not supported, it will always be copied", fqn, r.Storage)
		}
	}
	for fqn := range wanted {
		if !result.existing[fqn] {
			// e.g. dropped after the list of tables was retrieved
			result.fail(fqn, detectFailed)
			gplog.Verbose("[incremental] Table \"%v\" was not found on the source database", fqn)
		}
	}

	collectHeapSignatures(conn, heapRels, result)
	collectAOSignatures(conn, aoRels, result)

	// A table written by an in-progress transaction may already have its
	// pages flushed (so its mtime won't change again) although the change is
	// not committed yet. Don't trust the signature of such tables.
	locked, err := getWriteLockedRelations(conn)
	if err != nil {
		gplog.Warn("[incremental] Failed to check locks on source database: %v, all heap tables will be copied", err)
		for _, r := range heapRels {
			fqn := r.Schema + "." + r.Name
			if _, ok := result.sigs[fqn]; ok {
				result.fail(fqn, detectFailed)
			}
		}
	} else {
		for _, r := range append(heapRels, aoRels...) {
			fqn := r.Schema + "." + r.Name
			if _, ok := result.sigs[fqn]; ok && locked[r.Oid] {
				gplog.Verbose("[incremental] Table \"%v\" is being written by another session, it will be copied again in the next run", fqn)
				result.fail(fqn, detectBusy)
			}
		}
	}

	return result
}

// getRelationInfos returns the tables of the database; filter is an optional
// additional condition on pg_class c, e.g. "AND c.oid = 'x'::regclass".
func getRelationInfos(conn *dbconn.DBConn, filter string, whichConn ...int) ([]relationInfo, error) {
	var storageExpr, amJoin string
	persistenceExpr := `c.relpersistence::text`
	if isGPDBBefore(conn, "6") {
		// relpersistence doesn't exist yet, heap tables are not supported
		// on these versions anyway
		persistenceExpr = `'p'`
	}
	if isGPDBBefore(conn, "7") {
		storageExpr = `CASE c.relstorage WHEN 'h' THEN 'heap' WHEN 'a' THEN 'ao_row' WHEN 'c' THEN 'ao_column' ELSE c.relstorage::text END`
		amJoin = ""
	} else {
		storageExpr = `COALESCE(am.amname::text, '')`
		amJoin = `LEFT JOIN pg_am am ON c.relam = am.oid`
	}

	query := fmt.Sprintf(`
	SELECT quote_ident(n.nspname) AS schema,
		quote_ident(c.relname) AS name,
		c.oid::bigint AS oid,
		c.relkind::text AS relkind,
		c.relfilenode::bigint AS relfilenode,
		%s AS storage,
		COALESCE('pg_aoseg.' || quote_ident(sc.relname), '') AS segtable,
		COALESCE(lo.statime::text, '') AS lastddl,
		%s AS persistence
	FROM pg_class c
		JOIN pg_namespace n ON c.relnamespace = n.oid
		%s
		LEFT JOIN pg_appendonly ao ON ao.relid = c.oid
		LEFT JOIN pg_class sc ON sc.oid = ao.segrelid
		LEFT JOIN (SELECT objid, max(statime) AS statime FROM pg_stat_last_operation
			WHERE staactionname IN ('CREATE', 'ALTER', 'TRUNCATE') GROUP BY objid) lo ON lo.objid = c.oid
	WHERE c.relkind IN ('r', 'p', 'f')
		AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_aoseg', 'pg_toast', 'gp_toolkit', 'pg_bitmapindex')
		AND n.nspname NOT LIKE 'pg_temp_%%'
		%s`, storageExpr, persistenceExpr, amJoin, filter)

	gplog.Debug("[incremental] getRelationInfos, query is %v", query)
	rels := make([]relationInfo, 0)
	err := conn.Select(&rels, query, whichConn...)
	return rels, err
}

func getWriteLockedRelations(conn *dbconn.DBConn) (map[int64]bool, error) {
	query := `
	SELECT DISTINCT relation::bigint FROM pg_locks
	WHERE locktype = 'relation' AND granted AND relation IS NOT NULL
		AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
		AND mode IN ('RowExclusiveLock', 'ShareRowExclusiveLock', 'ExclusiveLock', 'AccessExclusiveLock')`
	oids := make([]int64, 0)
	if err := conn.Select(&oids, query); err != nil {
		return nil, err
	}
	result := make(map[int64]bool, len(oids))
	for _, o := range oids {
		result[o] = true
	}
	return result, nil
}

// getRelSegmentSize returns the size of a relation data file segment
// (RELSEG_SIZE * BLCKSZ, 1GB by default).
func getRelSegmentSize(conn *dbconn.DBConn) int64 {
	value, err := dbconn.SelectString(conn, "SELECT current_setting('segment_size')")
	if err != nil {
		gplog.Debug("[incremental] Failed to get segment_size: %v, assuming 1GB", err)
		return defaultRelSegmentSizeByte
	}
	size, err := parseSizeSetting(value)
	if err != nil || size <= 0 {
		gplog.Debug("[incremental] Failed to parse segment_size \"%v\", assuming 1GB", value)
		return defaultRelSegmentSizeByte
	}
	return size
}

func parseSizeSetting(value string) (int64, error) {
	value = strings.TrimSpace(value)
	units := []struct {
		suffix string
		mult   int64
	}{
		{"TB", 1024 * 1024 * 1024 * 1024},
		{"GB", 1024 * 1024 * 1024},
		{"MB", 1024 * 1024},
		{"kB", 1024},
		{"B", 1},
	}
	for _, u := range units {
		if strings.HasSuffix(value, u.suffix) {
			n, err := strconv.ParseInt(strings.TrimSpace(strings.TrimSuffix(value, u.suffix)), 10, 64)
			if err != nil {
				return 0, err
			}
			return n * u.mult, nil
		}
	}
	return strconv.ParseInt(value, 10, 64)
}

// checkpointSource flushes dirty buffers on all segments of the source
// cluster so that committed changes of heap tables are reflected in the mtime
// of their data files. It then waits long enough that every flush done by the
// checkpoint happened in an earlier second than the signature capture.
func checkpointSource(conn *dbconn.DBConn) error {
	gplog.Info("[incremental] Executing CHECKPOINT on source cluster...")
	if _, err := conn.Exec("CHECKPOINT"); err != nil {
		return err
	}
	time.Sleep(1100 * time.Millisecond)
	return nil
}

// collectInBatches runs query for rels in batches of batchSize. If the query
// of a batch fails, the tables of the batch are retried one by one, so that a
// single problematic table doesn't affect the change detection of the other
// tables. The tables that still fail are marked as failed in out. If every
// table of a batch fails on its own as well, the error is assumed not to be
// specific to a table (e.g. missing privileges) and the remaining tables are
// marked as failed without querying them.
func collectInBatches[T any](kind string, rels []relationInfo, batchSize int, out *sourceSignatures,
	query func([]relationInfo) ([]T, error), build func([]relationInfo, []T)) {
	for start := 0; start < len(rels); start += batchSize {
		end := start + batchSize
		if end > len(rels) {
			end = len(rels)
		}
		batch := rels[start:end]

		stats, err := query(batch)
		if err == nil {
			build(batch, stats)
			continue
		}
		if len(batch) > 1 {
			gplog.Verbose("[incremental] Failed to collect the change information of %v %v tables: %v, retrying table by table",
				len(batch), kind, err)
		}

		failed := 0
		var firstErr error
		for i := range batch {
			one := batch[i : i+1]
			if len(batch) > 1 {
				stats, err = query(one)
			}
			if err != nil {
				fqn := one[0].Schema + "." + one[0].Name
				gplog.Verbose("[incremental] Failed to collect the change information of %v table \"%v\": %v", kind, fqn, err)
				out.fail(fqn, detectFailed)
				if firstErr == nil {
					firstErr = err
				}
				failed++
				continue
			}
			build(one, stats)
		}
		if failed > 1 && failed == len(batch) {
			for _, r := range rels[end:] {
				out.fail(r.Schema+"."+r.Name, detectFailed)
			}
			gplog.Warn("[incremental] Failed to collect the change information of %v %v tables: %v, "+
				"the error doesn't seem to be specific to a table, all %v %v tables from here on will always be copied",
				failed, kind, firstErr, len(rels)-start, kind)
			return
		}
		if failed > 0 {
			gplog.Warn("[incremental] Failed to collect the change information of %v %v tables: %v, they will always be copied",
				failed, kind, firstErr)
		}
	}
}

func collectHeapSignatures(conn *dbconn.DBConn, rels []relationInfo, out *sourceSignatures) {
	if len(rels) == 0 {
		return
	}

	if isGPDBBefore(conn, "6") {
		gplog.Warn("[incremental] Change detection of heap tables requires GPDB 6 or later, %v heap tables will always be copied", len(rels))
		for _, r := range rels {
			out.fail(r.Schema+"."+r.Name, detectUnsupported)
		}
		return
	}

	if err := checkpointSource(conn); err != nil {
		gplog.Warn("[incremental] Failed to execute CHECKPOINT on source cluster: %v, %v heap tables will always be copied", err, len(rels))
		for _, r := range rels {
			out.fail(r.Schema+"."+r.Name, detectFailed)
		}
		return
	}

	segSize := getRelSegmentSize(conn)

	query := func(batch []relationInfo) ([]heapSegmentStat, error) {
		oids := make([]string, 0, len(batch))
		for _, r := range batch {
			oids = append(oids, strconv.FormatInt(r.Oid, 10))
		}

		// The clock is sampled before the files are examined, so a file
		// whose mtime is in an earlier second can only be modified again
		// with a later mtime.
		// Everything is evaluated per row of gp_dist_random('pg_class'), i.e.
		// on each primary segment against its own catalog and data files.
		// Using non-constant arguments is essential: the dispatcher would
		// otherwise pre-evaluate stable functions such as
		// pg_relation_filepath() on the coordinator.
		// Where the expressions (in particular the correlated subquery) are
		// evaluated is up to the planner. If they were evaluated on the
		// coordinator, pg_stat_file() would look at the coordinator's own
		// (always empty) file of the table and changes would go unnoticed.
		// gp_execution_segment() is therefore evaluated next to every
		// pg_stat_file() call and checked against gp_segment_id by
		// buildHeapSignatures.
		q := fmt.Sprintf(`
		SELECT gp_execution_segment() AS execseg,
			floor(extract(epoch FROM clock_timestamp()))::bigint AS nowsec,
			c.oid::bigint AS oid,
			c.gp_segment_id AS segid,
			c.relfilenode::bigint AS relfilenode,
			pg_relation_size(c.oid)::bigint AS size,
			(SELECT string_agg(gp_execution_segment()::text || ':' || f.n::text || '@' ||
					floor(extract(epoch FROM (pg_stat_file(pg_relation_filepath(c.oid) ||
						CASE WHEN f.n = 0 THEN '' ELSE '.' || f.n::text END)).modification))::bigint::text, ',' ORDER BY f.n)
				FROM generate_series(0, CASE WHEN pg_relation_size(c.oid) = 0 THEN 0
					ELSE ((pg_relation_size(c.oid) - 1) / %d)::int END) AS f(n)) AS files
		FROM gp_dist_random('pg_class') c
		WHERE c.oid IN (%s)`, segSize, strings.Join(oids, ","))

		gplog.Debug("[incremental] collectHeapSignatures, query is %v", q)
		stats := make([]heapSegmentStat, 0)
		err := conn.Select(&stats, q)
		return stats, err
	}

	collectInBatches("heap", rels, incrementalHeapBatchSize, out, query,
		func(batch []relationInfo, stats []heapSegmentStat) {
			buildHeapSignatures(batch, stats, segSize, out)
		})
}

// buildHeapSignatures turns the per-segment file information into one
// signature per table. Tables with an unstable, incomplete or untrustworthy
// signature are marked as busy or failed.
func buildHeapSignatures(rels []relationInfo, stats []heapSegmentStat, segSize int64, out *sourceSignatures) {
	perOid := make(map[int64][]heapSegmentStat)
	for _, s := range stats {
		perOid[s.Oid] = append(perOid[s.Oid], s)
	}

	wrongPlace := 0
	for _, r := range rels {
		fqn := r.Schema + "." + r.Name
		segs := perOid[r.Oid]
		if len(segs) == 0 {
			gplog.Verbose("[incremental] No file information of heap table \"%v\", it will always be copied", fqn)
			out.fail(fqn, detectFailed)
			continue
		}
		sort.Slice(segs, func(i, j int) bool { return segs[i].SegId < segs[j].SegId })

		ok := true
		parts := make([]string, 0, len(segs))
		for _, s := range segs {
			files, reason, status := parseHeapFiles(s, segSize)
			if reason != "" {
				if reason == heapFilesWrongSegment {
					wrongPlace++
				}
				gplog.Verbose("[incremental] Heap table \"%v\" on segment %v: %v, it will always be copied", fqn, s.SegId, reason)
				out.fail(fqn, status)
				ok = false
				break
			}
			parts = append(parts, fmt.Sprintf("%d:%d:%d:%s", s.SegId, s.Relfilenode, s.Size, files))
		}
		if !ok {
			continue
		}

		// The time of the last DDL is part of the signature, because some
		// DDL (e.g. ADD COLUMN with a default) changes the content of the
		// table without touching its data files.
		out.set(fqn, fmt.Sprintf("heap|%d|%s|%s", r.Relfilenode, r.LastDDL, strings.Join(parts, ";")))
	}
	if wrongPlace > 0 {
		gplog.Warn("[incremental] The file information of %v heap tables was not collected on their segments, "+
			"these tables will always be copied", wrongPlace)
	}
}

const heapFilesWrongSegment = "file information was not collected on the segment itself"

// parseHeapFiles validates the file list of one segment of a heap table and
// returns it as "<file no>@<mtime>,...". A non-empty reason means the
// information can't be used for change detection, status tells why.
func parseHeapFiles(s heapSegmentStat, segSize int64) (string, string, detectStatus) {
	if s.ExecSeg != s.SegId {
		return "", heapFilesWrongSegment, detectFailed
	}
	if s.Files == "" {
		return "", "no data file information", detectFailed
	}

	expected := int64(1)
	if s.Size > 0 && segSize > 0 {
		expected = (s.Size-1)/segSize + 1
	}

	entries := strings.Split(s.Files, ",")
	if int64(len(entries)) != expected {
		return "", fmt.Sprintf("expected %d data files, got %d", expected, len(entries)), detectFailed
	}

	files := make([]string, 0, len(entries))
	for i, f := range entries {
		colon := strings.Index(f, ":")
		at := strings.LastIndex(f, "@")
		if colon < 0 || at < colon {
			return "", fmt.Sprintf("malformed file information %q", f), detectFailed
		}
		execSeg, err1 := strconv.Atoi(f[:colon])
		fileNo, err2 := strconv.Atoi(f[colon+1 : at])
		mtime, err3 := strconv.ParseInt(f[at+1:], 10, 64)
		if err1 != nil || err2 != nil || err3 != nil || fileNo != i {
			return "", fmt.Sprintf("malformed file information %q", f), detectFailed
		}
		if execSeg != s.SegId {
			return "", heapFilesWrongSegment, detectFailed
		}
		// A file modified in the same second as the capture may be
		// modified again in that second without changing its mtime.
		if mtime >= s.NowSec {
			return "", "data file was modified during signature capture", detectBusy
		}
		files = append(files, fmt.Sprintf("%d@%d", fileNo, mtime))
	}
	return strings.Join(files, ","), "", 0
}

func collectAOSignatures(conn *dbconn.DBConn, rels []relationInfo, out *sourceSignatures) {
	if len(rels) == 0 {
		return
	}

	valid := make([]relationInfo, 0, len(rels))
	for _, r := range rels {
		if r.SegTable == "" {
			gplog.Verbose("[incremental] AO table \"%v.%v\" has no aoseg table, it will always be copied", r.Schema, r.Name)
			out.fail(r.Schema+"."+r.Name, detectFailed)
			continue
		}
		valid = append(valid, r)
	}

	query := func(batch []relationInfo) ([]aoStat, error) {
		return queryAOModcounts(conn, batch)
	}

	collectInBatches("AO", valid, incrementalAOBatchSize, out, query,
		func(batch []relationInfo, stats []aoStat) {
			buildAOSignatures(batch, stats, out)
		})
}

// queryAOModcounts returns the sum of modcount of all segment files of the
// given AO tables (which must have an aoseg table).
func queryAOModcounts(conn *dbconn.DBConn, rels []relationInfo, whichConn ...int) ([]aoStat, error) {
	// Since GPDB 7 (and in Cloudberry) the coordinator no longer keeps the AO
	// segment file metadata, it has to be read from the segments.
	fromSegments := !isGPDBBefore(conn, "7")

	subQueries := make([]string, 0, len(rels))
	for _, r := range rels {
		from := r.SegTable
		if fromSegments {
			from = fmt.Sprintf("gp_dist_random('%s')", utils.EscapeSingleQuotes(r.SegTable))
		}
		subQueries = append(subQueries, fmt.Sprintf(
			"SELECT %d::bigint AS oid, COALESCE(sum(modcount), 0)::bigint AS modcount FROM %s", r.Oid, from))
	}
	q := strings.Join(subQueries, "\nUNION ALL\n")

	gplog.Debug("[incremental] queryAOModcounts, query is %v", q)
	stats := make([]aoStat, 0)
	err := conn.Select(&stats, q, whichConn...)
	return stats, err
}

func buildAOSignatures(rels []relationInfo, stats []aoStat, out *sourceSignatures) {
	modcounts := make(map[int64]int64, len(stats))
	for _, s := range stats {
		modcounts[s.Oid] = s.Modcount
	}

	for _, r := range rels {
		fqn := r.Schema + "." + r.Name
		mc, ok := modcounts[r.Oid]
		if !ok {
			out.fail(fqn, detectFailed)
			continue
		}
		out.set(fqn, fmt.Sprintf("%s|%d|%d|%s", r.Storage, r.Relfilenode, mc, r.LastDDL))
	}
}
