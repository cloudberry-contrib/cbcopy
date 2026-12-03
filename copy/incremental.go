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
relfilenode of the destination table right after the copy, so that a
destination table that was truncated or recreated in the meantime is copied
again.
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
	CopiedAt        string `json:"copied_at"`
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

// Record stores the entry and appends it to the state file.
func (s *IncrementalState) Record(e incrementalStateEntry) error {
	e.Version = incrementalStateVersion
	if e.CopiedAt == "" {
		e.CopiedAt = time.Now().Format(time.RFC3339)
	}
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries[incrementalKey(e.SrcTable, e.DestTable)] = e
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

// IncrementalTracker decides which table pairs have to be copied in an
// incremental run and records the pairs that have been copied successfully.
type IncrementalTracker struct {
	state *IncrementalState

	// source table FQN -> signature captured before the copy ("" = unknown)
	srcSignatures map[string]string
	// destination table FQN -> relfilenode at the start of the run
	destRelfilenodes map[string]string

	unchanged []string
}

// NewIncrementalTracker captures the signatures of the source tables and the
// relfilenodes of the destination tables.
func NewIncrementalTracker(state *IncrementalState, srcConn, destConn *dbconn.DBConn,
	srcTables, destTables []option.Table) *IncrementalTracker {
	t := &IncrementalTracker{
		state:            state,
		srcSignatures:    make(map[string]string),
		destRelfilenodes: make(map[string]string),
	}

	if len(srcTables) == 0 {
		return t
	}

	gplog.Info("[incremental] Collecting change signatures of %v source tables in database \"%v\"...",
		len(srcTables), srcConn.DBName)
	start := time.Now()
	t.srcSignatures = collectSourceSignatures(srcConn, srcTables)
	t.destRelfilenodes = collectDestRelfilenodes(destConn)
	gplog.Info("[incremental] Finished collecting change signatures, elapsed time: %v", time.Since(start))

	return t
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

// Filter drops the unchanged pairs from the parallel src/dest arrays.
func (t *IncrementalTracker) Filter(src, dst []option.Table) ([]option.Table, []option.Table) {
	keptSrc := make([]option.Table, 0, len(src))
	keptDst := make([]option.Table, 0, len(dst))
	for i := range src {
		srcFQN := src[i].Schema + "." + src[i].Name
		destFQN := dst[i].Schema + "." + dst[i].Name
		if t.isUnchanged(srcFQN, destFQN) {
			t.unchanged = append(t.unchanged, srcFQN+" => "+destFQN)
			gplog.Debug("[incremental] Table \"%v\" => \"%v\" is unchanged since the last copy, skipped", srcFQN, destFQN)
			continue
		}
		keptSrc = append(keptSrc, src[i])
		keptDst = append(keptDst, dst[i])
	}
	return keptSrc, keptDst
}

func (t *IncrementalTracker) isUnchanged(srcFQN, destFQN string) bool {
	if t.state == nil {
		return false
	}
	e, ok := t.state.Get(srcFQN, destFQN)
	if !ok {
		return false
	}
	sig := t.srcSignatures[srcFQN]
	destRel := t.destRelfilenodes[destFQN]
	return isPairUnchanged(e, sig, destRel)
}

func isPairUnchanged(e incrementalStateEntry, currentSig, currentDestRelfilenode string) bool {
	if e.SrcSignature == "" || currentSig == "" || e.SrcSignature != currentSig {
		return false
	}
	if e.DestRelfilenode == "" || currentDestRelfilenode == "" || e.DestRelfilenode != currentDestRelfilenode {
		return false
	}
	return true
}

// Unchanged returns the pairs that were skipped by Filter.
func (t *IncrementalTracker) Unchanged() []string {
	return t.unchanged
}

// RecordSuccess records a successfully copied (and committed) table pair. The
// recorded signature is the one captured before the copy started, so that a
// change during the copy is detected by the next run.
func (t *IncrementalTracker) RecordSuccess(destConn *dbconn.DBConn, workerID int, src, dst option.Table) {
	srcFQN := src.Schema + "." + src.Name
	destFQN := dst.Schema + "." + dst.Name

	destRel, err := queryDestRelfilenode(destConn, workerID, destFQN)
	if err != nil {
		gplog.Warn("[Worker %v] [incremental] Failed to get relfilenode of destination table \"%v\": %v, "+
			"it will be copied again in the next incremental run", workerID, destFQN, err)
		destRel = ""
	}

	err = t.state.Record(incrementalStateEntry{
		SrcTable:        srcFQN,
		DestTable:       destFQN,
		SrcSignature:    t.srcSignatures[srcFQN],
		DestRelfilenode: destRel,
	})
	if err != nil {
		gplog.Warn("[Worker %v] [incremental] Failed to record state of table \"%v\": %v", workerID, srcFQN, err)
	}
}

func queryDestRelfilenode(conn *dbconn.DBConn, workerID int, destFQN string) (string, error) {
	query := fmt.Sprintf(`SELECT relfilenode::bigint FROM pg_class WHERE oid = '%s'::regclass`,
		utils.EscapeSingleQuotes(destFQN))
	results := make([]int64, 0)
	if err := conn.Select(&results, query, workerID); err != nil {
		return "", err
	}
	if len(results) != 1 {
		return "", fmt.Errorf("unexpected number of rows: %v", len(results))
	}
	return strconv.FormatInt(results[0], 10), nil
}

func collectDestRelfilenodes(conn *dbconn.DBConn) map[string]string {
	query := `
	SELECT quote_ident(n.nspname) AS schema, quote_ident(c.relname) AS name, c.relfilenode::bigint AS relfilenode
	FROM pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid
	WHERE c.relkind = 'r'
		AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_aoseg', 'pg_toast', 'gp_toolkit', 'pg_bitmapindex')
		AND n.nspname NOT LIKE 'pg_temp_%'`
	rows := make([]struct {
		Schema      string
		Name        string
		Relfilenode int64
	}, 0)
	result := make(map[string]string)
	if err := conn.Select(&rows, query); err != nil {
		gplog.Warn("[incremental] Failed to get relfilenodes of destination tables: %v, all tables will be copied", err)
		return result
	}
	for _, r := range rows {
		result[r.Schema+"."+r.Name] = strconv.FormatInt(r.Relfilenode, 10)
	}
	return result
}

func isGPDBBefore(conn *dbconn.DBConn, version string) bool {
	return conn.Version.IsGPDB() && conn.Version.Before(version)
}

// collectSourceSignatures returns a signature for every table in tables. An
// empty signature means that changes can't be detected for that table.
func collectSourceSignatures(conn *dbconn.DBConn, tables []option.Table) map[string]string {
	wanted := make(map[string]bool, len(tables))
	for _, t := range tables {
		wanted[t.Schema+"."+t.Name] = true
	}

	signatures := make(map[string]string, len(tables))

	rels, err := getRelationInfos(conn)
	if err != nil {
		gplog.Warn("[incremental] Failed to get table information on source database: %v, all tables will be copied", err)
		return signatures
	}

	heapRels := make([]relationInfo, 0)
	aoRels := make([]relationInfo, 0)
	unsupported := 0
	for _, r := range rels {
		fqn := r.Schema + "." + r.Name
		if !wanted[fqn] {
			continue
		}
		switch {
		case r.Storage == storageHeap && r.Persistence != "p":
			// CHECKPOINT doesn't flush buffers of unlogged tables, so the
			// mtime of their files can't be used to detect changes.
			unsupported++
			gplog.Verbose("[incremental] Table \"%v\" is not a permanent table, change detection is not supported, it will always be copied", fqn)
		case r.Storage == storageHeap:
			heapRels = append(heapRels, r)
		case r.Storage == storageAORow || r.Storage == storageAOColumn:
			aoRels = append(aoRels, r)
		default:
			unsupported++
			gplog.Verbose("[incremental] Table \"%v\" uses storage \"%v\", change detection is not supported, it will always be copied", fqn, r.Storage)
		}
	}
	if unsupported > 0 {
		gplog.Info("[incremental] %v tables use a storage type without change detection support, they will always be copied", unsupported)
	}

	for k, v := range collectHeapSignatures(conn, heapRels) {
		signatures[k] = v
	}
	for k, v := range collectAOSignatures(conn, aoRels) {
		signatures[k] = v
	}

	// A table written by an in-progress transaction may already have its
	// pages flushed (so its mtime won't change again) although the change is
	// not committed yet. Don't trust the signature of such tables.
	locked, err := getWriteLockedRelations(conn)
	if err != nil {
		gplog.Warn("[incremental] Failed to check locks on source database: %v, all heap tables will be copied", err)
		for _, r := range heapRels {
			delete(signatures, r.Schema+"."+r.Name)
		}
	} else {
		for _, r := range append(heapRels, aoRels...) {
			if locked[r.Oid] {
				fqn := r.Schema + "." + r.Name
				gplog.Verbose("[incremental] Table \"%v\" is being written by another session, it will be copied again in the next run", fqn)
				delete(signatures, fqn)
			}
		}
	}

	return signatures
}

func getRelationInfos(conn *dbconn.DBConn) ([]relationInfo, error) {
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
	WHERE c.relkind = 'r'
		AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_aoseg', 'pg_toast', 'gp_toolkit', 'pg_bitmapindex')
		AND n.nspname NOT LIKE 'pg_temp_%%'`, storageExpr, persistenceExpr, amJoin)

	gplog.Debug("[incremental] getRelationInfos, query is %v", query)
	rels := make([]relationInfo, 0)
	err := conn.Select(&rels, query)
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

func collectHeapSignatures(conn *dbconn.DBConn, rels []relationInfo) map[string]string {
	result := make(map[string]string)
	if len(rels) == 0 {
		return result
	}

	if isGPDBBefore(conn, "6") {
		gplog.Warn("[incremental] Change detection of heap tables requires GPDB 6 or later, %v heap tables will always be copied", len(rels))
		return result
	}

	if err := checkpointSource(conn); err != nil {
		gplog.Warn("[incremental] Failed to execute CHECKPOINT on source cluster: %v, %v heap tables will always be copied", err, len(rels))
		return result
	}

	segSize := getRelSegmentSize(conn)

	for start := 0; start < len(rels); start += incrementalHeapBatchSize {
		end := start + incrementalHeapBatchSize
		if end > len(rels) {
			end = len(rels)
		}
		batch := rels[start:end]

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
		query := fmt.Sprintf(`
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

		gplog.Debug("[incremental] collectHeapSignatures, query is %v", query)
		stats := make([]heapSegmentStat, 0)
		if err := conn.Select(&stats, query); err != nil {
			gplog.Warn("[incremental] Failed to collect file information of heap tables: %v, %v heap tables will always be copied", err, len(batch))
			continue
		}

		for k, v := range buildHeapSignatures(batch, stats, segSize) {
			result[k] = v
		}
	}

	return result
}

// buildHeapSignatures turns the per-segment file information into one
// signature per table. Tables with an unstable, incomplete or untrustworthy
// signature are left out.
func buildHeapSignatures(rels []relationInfo, stats []heapSegmentStat, segSize int64) map[string]string {
	perOid := make(map[int64][]heapSegmentStat)
	for _, s := range stats {
		perOid[s.Oid] = append(perOid[s.Oid], s)
	}

	result := make(map[string]string)
	wrongPlace := 0
	for _, r := range rels {
		fqn := r.Schema + "." + r.Name
		segs := perOid[r.Oid]
		if len(segs) == 0 {
			continue
		}
		sort.Slice(segs, func(i, j int) bool { return segs[i].SegId < segs[j].SegId })

		ok := true
		parts := make([]string, 0, len(segs))
		for _, s := range segs {
			files, reason := parseHeapFiles(s, segSize)
			if reason != "" {
				if reason == heapFilesWrongSegment {
					wrongPlace++
				}
				gplog.Verbose("[incremental] Heap table \"%v\" on segment %v: %v, it will always be copied", fqn, s.SegId, reason)
				ok = false
				break
			}
			parts = append(parts, fmt.Sprintf("%d:%d:%d:%s", s.SegId, s.Relfilenode, s.Size, files))
		}
		if !ok {
			continue
		}

		result[fqn] = fmt.Sprintf("heap|%d|%s", r.Relfilenode, strings.Join(parts, ";"))
	}
	if wrongPlace > 0 {
		gplog.Warn("[incremental] The file information of %v heap tables was not collected on their segments, "+
			"these tables will always be copied", wrongPlace)
	}
	return result
}

const heapFilesWrongSegment = "file information was not collected on the segment itself"

// parseHeapFiles validates the file list of one segment of a heap table and
// returns it as "<file no>@<mtime>,...". A non-empty reason means the
// information can't be used for change detection.
func parseHeapFiles(s heapSegmentStat, segSize int64) (string, string) {
	if s.ExecSeg != s.SegId {
		return "", heapFilesWrongSegment
	}
	if s.Files == "" {
		return "", "no data file information"
	}

	expected := int64(1)
	if s.Size > 0 && segSize > 0 {
		expected = (s.Size-1)/segSize + 1
	}

	entries := strings.Split(s.Files, ",")
	if int64(len(entries)) != expected {
		return "", fmt.Sprintf("expected %d data files, got %d", expected, len(entries))
	}

	files := make([]string, 0, len(entries))
	for i, f := range entries {
		colon := strings.Index(f, ":")
		at := strings.LastIndex(f, "@")
		if colon < 0 || at < colon {
			return "", fmt.Sprintf("malformed file information %q", f)
		}
		execSeg, err1 := strconv.Atoi(f[:colon])
		fileNo, err2 := strconv.Atoi(f[colon+1 : at])
		mtime, err3 := strconv.ParseInt(f[at+1:], 10, 64)
		if err1 != nil || err2 != nil || err3 != nil || fileNo != i {
			return "", fmt.Sprintf("malformed file information %q", f)
		}
		if execSeg != s.SegId {
			return "", heapFilesWrongSegment
		}
		// A file modified in the same second as the capture may be
		// modified again in that second without changing its mtime.
		if mtime >= s.NowSec {
			return "", "data file was modified during signature capture"
		}
		files = append(files, fmt.Sprintf("%d@%d", fileNo, mtime))
	}
	return strings.Join(files, ","), ""
}

func collectAOSignatures(conn *dbconn.DBConn, rels []relationInfo) map[string]string {
	result := make(map[string]string)
	if len(rels) == 0 {
		return result
	}

	// Since GPDB 7 (and in Cloudberry) the coordinator no longer keeps the AO
	// segment file metadata, it has to be read from the segments.
	fromSegments := !isGPDBBefore(conn, "7")

	valid := make([]relationInfo, 0, len(rels))
	for _, r := range rels {
		if r.SegTable == "" {
			gplog.Verbose("[incremental] AO table \"%v.%v\" has no aoseg table, it will always be copied", r.Schema, r.Name)
			continue
		}
		valid = append(valid, r)
	}

	for start := 0; start < len(valid); start += incrementalAOBatchSize {
		end := start + incrementalAOBatchSize
		if end > len(valid) {
			end = len(valid)
		}
		batch := valid[start:end]

		subQueries := make([]string, 0, len(batch))
		for _, r := range batch {
			from := r.SegTable
			if fromSegments {
				from = fmt.Sprintf("gp_dist_random('%s')", utils.EscapeSingleQuotes(r.SegTable))
			}
			subQueries = append(subQueries, fmt.Sprintf(
				"SELECT %d::bigint AS oid, COALESCE(sum(modcount), 0)::bigint AS modcount FROM %s", r.Oid, from))
		}
		query := strings.Join(subQueries, "\nUNION ALL\n")

		gplog.Debug("[incremental] collectAOSignatures, query is %v", query)
		stats := make([]aoStat, 0)
		if err := conn.Select(&stats, query); err != nil {
			gplog.Warn("[incremental] Failed to collect modcount of AO tables: %v, %v AO tables will always be copied", err, len(batch))
			continue
		}

		for k, v := range buildAOSignatures(batch, stats) {
			result[k] = v
		}
	}

	return result
}

func buildAOSignatures(rels []relationInfo, stats []aoStat) map[string]string {
	modcounts := make(map[int64]int64, len(stats))
	for _, s := range stats {
		modcounts[s.Oid] = s.Modcount
	}

	result := make(map[string]string)
	for _, r := range rels {
		mc, ok := modcounts[r.Oid]
		if !ok {
			continue
		}
		result[r.Schema+"."+r.Name] = fmt.Sprintf("%s|%d|%d|%s", r.Storage, r.Relfilenode, mc, r.LastDDL)
	}
	return result
}
