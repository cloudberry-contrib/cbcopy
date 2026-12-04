package copy

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cloudberry-contrib/cbcopy/internal/testhelper"
	"github.com/cloudberry-contrib/cbcopy/option"
	"github.com/spf13/pflag"
)

func init() {
	testhelper.SetupTestLogger()
}

func TestIncrementalStateRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "state")

	s, err := OpenIncrementalState(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if s.Len() != 0 {
		t.Fatalf("expected empty state, got %d", s.Len())
	}
	mustRecord := func(e incrementalStateEntry) {
		if err := s.Record(e); err != nil {
			t.Fatalf("record: %v", err)
		}
	}
	mustRecord(incrementalStateEntry{SrcTable: "public.a", DestTable: "public.a", SrcSignature: "sig1", DestRelfilenode: "10"})
	mustRecord(incrementalStateEntry{SrcTable: "public.b", DestTable: "public.x", SrcSignature: "sig2", DestRelfilenode: "11"})
	// a later record of the same pair overrides the earlier one
	mustRecord(incrementalStateEntry{SrcTable: "public.a", DestTable: "public.a", SrcSignature: "sig3", DestRelfilenode: "12"})

	// Simulate an interrupted run: reopen without Close() (the lock of a
	// killed process is released by the OS), the appended records must be
	// visible and the last one must win.
	unlockIncrementalState(s.lockF)
	s.lockF = nil
	s2, err := OpenIncrementalState(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if s2.Len() != 2 {
		t.Fatalf("expected 2 entries, got %d", s2.Len())
	}
	e, ok := s2.Get("public.a", "public.a")
	if !ok || e.SrcSignature != "sig3" || e.DestRelfilenode != "12" {
		t.Fatalf("unexpected entry %+v (found=%v)", e, ok)
	}
	if _, ok := s2.Get("public.b", "public.b"); ok {
		t.Fatalf("pair public.b => public.b must not exist")
	}
	s2.Close()

	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if n := strings.Count(string(data), "\n"); n != 2 {
		t.Fatalf("expected compacted file with 2 lines, got %d:\n%s", n, data)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("temporary file must be removed")
	}
}

func TestIncrementalStateIgnoresMalformedLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	content := `{"v":1,"src":"public.a","dest":"public.a","sig":"s","dest_relfilenode":"1"}
not json
{"v":1,"src":"","dest":"public.b"}
{"v":1,"src":"public.c","dest":"public.c","sig":"s","dest_relfil`
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	s, err := OpenIncrementalState(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer s.Close()
	if s.Len() != 1 {
		t.Fatalf("expected 1 valid entry, got %d", s.Len())
	}
	if _, ok := s.Get("public.a", "public.a"); !ok {
		t.Fatalf("expected entry public.a")
	}
}

func TestIncrementalStateRepairsTornLastLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	// the last record was only partially written, without a newline
	content := `{"v":1,"src":"public.a","dest":"public.a","sig":"s","dest_relfilenode":"1"}
{"v":1,"src":"public.b","dest":"public.b","sig":"s","dest_rel`
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	s, err := OpenIncrementalState(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := s.Record(incrementalStateEntry{SrcTable: "public.c", DestTable: "public.c", SrcSignature: "s", DestRelfilenode: "3"}); err != nil {
		t.Fatalf("record: %v", err)
	}
	// simulate a crash: release the lock without compacting the file
	unlockIncrementalState(s.lockF)
	s.lockF = nil

	s2, err := OpenIncrementalState(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
	if _, ok := s2.Get("public.c", "public.c"); !ok {
		t.Fatalf("record appended after a torn line must not be lost")
	}
	if _, ok := s2.Get("public.a", "public.a"); !ok {
		t.Fatalf("expected entry public.a")
	}
	if s2.Len() != 2 {
		t.Fatalf("expected 2 entries, got %d", s2.Len())
	}
}

func TestIncrementalStateIsLocked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")

	s, err := OpenIncrementalState(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := OpenIncrementalState(path); err == nil || !strings.Contains(err.Error(), "in use by another cbcopy process") {
		t.Fatalf("expected lock error, got %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// the lock is released by Close
	s2, err := OpenIncrementalState(path)
	if err != nil {
		t.Fatalf("open after close: %v", err)
	}
	s2.Close()
}

func TestCheckDuplicateDestTables(t *testing.T) {
	src := []option.Table{{Schema: "public", Name: "a"}, {Schema: "public", Name: "b"}, {Schema: "s2", Name: "a"}}

	if err := CheckDuplicateDestTables(src, src); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	dst := []option.Table{{Schema: "public", Name: "x"}, {Schema: "public", Name: "b"}, {Schema: "public", Name: "x"}}
	err := CheckDuplicateDestTables(src, dst)
	if err == nil || !strings.Contains(err.Error(), `"public.a" and "s2.a" => "public.x"`) {
		t.Fatalf("expected duplicate error, got %v", err)
	}
}

func TestComparePair(t *testing.T) {
	e := incrementalStateEntry{SrcSignature: "sig", DestRelfilenode: "100", DestSignature: "heap|8192"}
	cases := []struct {
		name           string
		entry          incrementalStateEntry
		sig, rel, dest string
		want           pairStatus
	}{
		{"same", e, "sig", "100", "heap|8192", pairUnchanged},
		{"source changed", e, "sig2", "100", "heap|8192", pairChanged},
		{"source changed and dest changed", e, "sig2", "101", "heap|0", pairChanged},
		{"source signature unknown", e, "", "100", "heap|8192", pairChanged},
		{"recorded signature unknown", incrementalStateEntry{DestRelfilenode: "100", DestSignature: "heap|8192"}, "", "100", "heap|8192", pairChanged},
		{"dest truncated or recreated", e, "sig", "101", "heap|8192", pairDestChanged},
		{"dest written", e, "sig", "100", "heap|16384", pairDestChanged},
		{"dest missing", e, "sig", "", "", pairChanged},
		{"dest signature unknown", e, "sig", "100", "", pairChanged},
		{"recorded dest unknown", incrementalStateEntry{SrcSignature: "sig"}, "sig", "100", "heap|8192", pairChanged},
		// state written by an older version without destination signature
		{"recorded dest signature unknown", incrementalStateEntry{SrcSignature: "sig", DestRelfilenode: "100"}, "sig", "100", "heap|8192", pairChanged},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := comparePair(tc.entry, tc.sig, tc.rel, tc.dest); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestIncrementalTrackerFilter(t *testing.T) {
	s, err := OpenIncrementalState(filepath.Join(t.TempDir(), "state"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, e := range []incrementalStateEntry{
		{SrcTable: "public.same", DestTable: "public.same", SrcSignature: "s1", DestRelfilenode: "1", DestSignature: "d1"},
		{SrcTable: "public.changed", DestTable: "public.changed", SrcSignature: "s2", DestRelfilenode: "2", DestSignature: "d2"},
		{SrcTable: "public.renamed", DestTable: "public.old_target", SrcSignature: "s3", DestRelfilenode: "3", DestSignature: "d3"},
		{SrcTable: "public.dest_written", DestTable: "public.dest_written", SrcSignature: "s5", DestRelfilenode: "5", DestSignature: "d5"},
	} {
		if err := s.Record(e); err != nil {
			t.Fatal(err)
		}
	}

	tracker := &IncrementalTracker{
		state: s,
		srcSignatures: map[string]string{
			"public.same":         "s1",
			"public.changed":      "s2-new",
			"public.renamed":      "s3",
			"public.new":          "s4",
			"public.dest_written": "s5",
		},
		destRelfilenodes: map[string]string{
			"public.same":         "1",
			"public.changed":      "2",
			"public.new_target":   "3",
			"public.new":          "4",
			"public.dest_written": "5",
		},
		destSignatures: map[string]string{
			"public.same":         "d1",
			"public.changed":      "d2",
			"public.new_target":   "d3",
			"public.new":          "d4",
			"public.dest_written": "d5-new",
		},
	}

	src := []option.Table{{Schema: "public", Name: "same"}, {Schema: "public", Name: "changed"},
		{Schema: "public", Name: "renamed"}, {Schema: "public", Name: "new"}, {Schema: "public", Name: "dest_written"}}
	dst := []option.Table{{Schema: "public", Name: "same"}, {Schema: "public", Name: "changed"},
		{Schema: "public", Name: "new_target"}, {Schema: "public", Name: "new"}, {Schema: "public", Name: "dest_written"}}

	keptSrc, keptDst := tracker.Filter(src, dst)
	if len(keptSrc) != 4 || len(keptDst) != 4 {
		t.Fatalf("expected 4 kept pairs, got %v / %v", keptSrc, keptDst)
	}
	if d := tracker.DestChanged(); len(d) != 1 || d[0] != "public.dest_written => public.dest_written" {
		t.Fatalf("unexpected dest changed list %v", d)
	}
	for i, want := range []string{"changed", "renamed", "new", "dest_written"} {
		if keptSrc[i].Name != want {
			t.Fatalf("kept[%d] = %v, want %v", i, keptSrc[i].Name, want)
		}
	}
	if keptDst[1].Name != "new_target" {
		t.Fatalf("src/dest arrays must stay aligned, got %v", keptDst)
	}
	if u := tracker.Unchanged(); len(u) != 1 || u[0] != "public.same => public.same" {
		t.Fatalf("unexpected unchanged list %v", u)
	}
}

func TestBuildHeapSignatures(t *testing.T) {
	rels := []relationInfo{
		{Schema: "public", Name: "stable", Oid: 1, Relfilenode: 11, LastDDL: "2026-01-01 00:00:00+08"},
		{Schema: "public", Name: "unstable", Oid: 2, Relfilenode: 22},
		{Schema: "public", Name: "missing", Oid: 3, Relfilenode: 33},
		{Schema: "public", Name: "nofiles", Oid: 4, Relfilenode: 44},
		{Schema: "public", Name: "on_coordinator", Oid: 5, Relfilenode: 55},
		{Schema: "public", Name: "subquery_on_coordinator", Oid: 6, Relfilenode: 66},
		{Schema: "public", Name: "file_missing", Oid: 7, Relfilenode: 77},
		{Schema: "public", Name: "file_out_of_order", Oid: 8, Relfilenode: 88},
	}
	wantStatus := map[string]detectStatus{
		"public.unstable":                detectBusy,
		"public.missing":                 detectFailed,
		"public.nofiles":                 detectFailed,
		"public.on_coordinator":          detectFailed,
		"public.subquery_on_coordinator": detectFailed,
		"public.file_missing":            detectFailed,
		"public.file_out_of_order":       detectFailed,
	}
	const segSize = 8192
	stats := []heapSegmentStat{
		// segment order in the result must not matter
		{ExecSeg: 1, Oid: 1, SegId: 1, Relfilenode: 101, Size: 8192, Files: "1:0@1000", NowSec: 2000},
		{ExecSeg: 0, Oid: 1, SegId: 0, Relfilenode: 100, Size: 16384, Files: "0:0@1000,0:1@1500", NowSec: 2000},
		{ExecSeg: 0, Oid: 2, SegId: 0, Relfilenode: 200, Size: 8192, Files: "0:0@1000", NowSec: 2000},
		{ExecSeg: 1, Oid: 2, SegId: 1, Relfilenode: 201, Size: 8192, Files: "1:0@2000", NowSec: 2000},
		{ExecSeg: 0, Oid: 4, SegId: 0, Relfilenode: 400, Size: 0, Files: "", NowSec: 2000},
		// evaluated on the coordinator instead of the segments
		{ExecSeg: -1, Oid: 5, SegId: 0, Relfilenode: 500, Size: 8192, Files: "-1:0@1000", NowSec: 2000},
		{ExecSeg: 0, Oid: 6, SegId: 0, Relfilenode: 600, Size: 8192, Files: "-1:0@1000", NowSec: 2000},
		{ExecSeg: 0, Oid: 7, SegId: 0, Relfilenode: 700, Size: 16384, Files: "0:0@1000", NowSec: 2000},
		{ExecSeg: 0, Oid: 8, SegId: 0, Relfilenode: 800, Size: 16384, Files: "0:1@1000,0:0@1000", NowSec: 2000},
	}

	out := newSourceSignatures()
	buildHeapSignatures(rels, stats, segSize, out)
	// the last DDL time is part of the signature
	want := "heap|11|2026-01-01 00:00:00+08|0:100:16384:0@1000,1@1500;1:101:8192:0@1000"
	if out.sigs["public.stable"] != want {
		t.Fatalf("got %q, want %q", out.sigs["public.stable"], want)
	}
	if len(out.sigs) != 1 {
		t.Fatalf("only public.stable must have a signature, got %v", out.sigs)
	}
	for fqn, st := range wantStatus {
		if out.undetected[fqn] != st {
			t.Fatalf("status of %v = %v, want %v", fqn, out.undetected[fqn], st)
		}
	}

	// reversed input order must give the same signature
	reversed := newSourceSignatures()
	buildHeapSignatures(rels[:1], []heapSegmentStat{stats[1], stats[0]}, segSize, reversed)
	if got := reversed.sigs["public.stable"]; got != want {
		t.Fatalf("signature depends on segment order: %q", got)
	}
}

func TestBuildAOSignatures(t *testing.T) {
	rels := []relationInfo{
		{Schema: "public", Name: "ao", Oid: 1, Relfilenode: 11, Storage: storageAORow, LastDDL: "2026-01-01 00:00:00+08"},
		{Schema: "public", Name: "co", Oid: 2, Relfilenode: 22, Storage: storageAOColumn},
		{Schema: "public", Name: "failed", Oid: 3, Relfilenode: 33, Storage: storageAORow},
	}
	out := newSourceSignatures()
	buildAOSignatures(rels, []aoStat{{Oid: 1, Modcount: 5}, {Oid: 2, Modcount: 0}}, out)
	if out.sigs["public.ao"] != "ao_row|11|5|2026-01-01 00:00:00+08" {
		t.Fatalf("unexpected signature %q", out.sigs["public.ao"])
	}
	if out.sigs["public.co"] != "ao_column|22|0|" {
		t.Fatalf("unexpected signature %q", out.sigs["public.co"])
	}
	if _, ok := out.sigs["public.failed"]; ok || out.undetected["public.failed"] != detectFailed {
		t.Fatalf("table without modcount must be marked as failed")
	}
}

func TestCollectInBatchesRetriesTableByTable(t *testing.T) {
	rels := make([]relationInfo, 5)
	for i := range rels {
		rels[i] = relationInfo{Schema: "public", Name: fmt.Sprintf("t%d", i), Oid: int64(i)}
	}
	calls := 0
	query := func(batch []relationInfo) ([]int64, error) {
		calls++
		oids := make([]int64, 0, len(batch))
		for _, r := range batch {
			// a single broken table makes the whole batch fail
			if r.Name == "t1" {
				return nil, fmt.Errorf("broken")
			}
			oids = append(oids, r.Oid)
		}
		return oids, nil
	}
	out := newSourceSignatures()
	collectInBatches("test", rels, 3, out, query, func(batch []relationInfo, oids []int64) {
		for _, o := range oids {
			out.set(fmt.Sprintf("public.t%d", o), "sig")
		}
	})
	// batch [t0 t1 t2] fails and is retried one by one, batch [t3 t4] succeeds
	if calls != 5 {
		t.Fatalf("expected 5 queries, got %d", calls)
	}
	for _, name := range []string{"public.t0", "public.t2", "public.t3", "public.t4"} {
		if out.sigs[name] != "sig" {
			t.Fatalf("%v must have a signature, got %v", name, out.sigs)
		}
	}
	if out.undetected["public.t1"] != detectFailed || len(out.undetected) != 1 {
		t.Fatalf("only public.t1 must fail, got %v", out.undetected)
	}
}

func TestCollectInBatchesStopsOnGeneralError(t *testing.T) {
	rels := make([]relationInfo, 10)
	for i := range rels {
		rels[i] = relationInfo{Schema: "public", Name: fmt.Sprintf("t%d", i), Oid: int64(i)}
	}
	calls := 0
	query := func(batch []relationInfo) ([]int64, error) {
		calls++
		return nil, fmt.Errorf("permission denied")
	}
	out := newSourceSignatures()
	collectInBatches("test", rels, 3, out, query, func([]relationInfo, []int64) {
		t.Fatalf("build must not be called")
	})
	// first batch + its 3 single-table retries, then no more queries
	if calls != 4 {
		t.Fatalf("expected 4 queries, got %d", calls)
	}
	if len(out.undetected) != len(rels) {
		t.Fatalf("all tables must be marked as failed, got %v", out.undetected)
	}
}

func TestReportDetection(t *testing.T) {
	sigs := newSourceSignatures()
	sigs.set("public.a", "sig")
	sigs.fail("public.b", detectUnsupported)
	sigs.fail("public.c", detectBusy)
	if err := reportDetection(sigs, 3, nil, true); err != nil {
		t.Fatalf("unsupported and busy tables must not fail strict mode: %v", err)
	}
	if err := reportDetection(sigs, 3, []string{"public.x"}, true); err == nil || !strings.Contains(err.Error(), "public.x") {
		t.Fatalf("expected strict mode error naming destination table public.x, got %v", err)
	}
	sigs.fail("public.d", detectFailed)
	if err := reportDetection(sigs, 4, []string{"public.x"}, false); err != nil {
		t.Fatalf("unexpected error without strict mode: %v", err)
	}
	err := reportDetection(sigs, 4, nil, true)
	if err == nil || !strings.Contains(err.Error(), "public.d") {
		t.Fatalf("expected strict mode error naming public.d, got %v", err)
	}
}

func TestMissingDestTables(t *testing.T) {
	src := []option.Table{{Schema: "public", Name: "a"}, {Schema: "public", Name: "b"}}
	dst := []option.Table{{Schema: "public", Name: "a"}, {Schema: "s2", Name: "b"}}

	unknown := &IncrementalTracker{}
	if m := unknown.MissingDestTables(src, dst); len(m) != 0 {
		t.Fatalf("nothing is missing if the destination tables are unknown, got %v", m)
	}
	tracker := &IncrementalTracker{destExisting: map[string]bool{"public.a": true, "public.b": true}}
	if m := tracker.MissingDestTables(src, dst); len(m) != 1 || m[0] != "public.b => s2.b" {
		t.Fatalf("unexpected missing tables %v", m)
	}
}

func TestCheckOrphans(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	s, err := OpenIncrementalState(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []incrementalStateEntry{
		{SrcTable: "public.alive", DestTable: "public.alive", SrcSignature: "s1", DestRelfilenode: "1"},
		{SrcTable: "public.dropped", DestTable: "public.dropped", SrcSignature: "s2", DestRelfilenode: "2"},
		{SrcTable: "public.gone", DestTable: "public.gone", SrcSignature: "s3", DestRelfilenode: "3"},
	} {
		if err := s.Record(e); err != nil {
			t.Fatal(err)
		}
	}

	tracker := &IncrementalTracker{
		state:        s,
		srcExisting:  map[string]bool{"public.alive": true},
		destExisting: map[string]bool{"public.alive": true, "public.dropped": true},
	}
	orphans := tracker.CheckOrphans()
	if len(orphans) != 1 || orphans[0] != "public.dropped => public.dropped" {
		t.Fatalf("unexpected orphans %v", orphans)
	}
	if _, ok := s.Get("public.gone", "public.gone"); ok {
		t.Fatalf("record of a pair that no longer exists on both sides must be removed")
	}

	// the deletion survives an interrupted run (no compaction)
	unlockIncrementalState(s.lockF)
	s.lockF = nil
	s2, err := OpenIncrementalState(path)
	if err != nil {
		t.Fatal(err)
	}
	if s2.Len() != 2 {
		t.Fatalf("expected 2 entries after reload, got %d", s2.Len())
	}
	if _, ok := s2.Get("public.gone", "public.gone"); ok {
		t.Fatalf("deleted record came back after reload")
	}
	s2.Close()
	s.Close()

	// unknown source tables: nothing is reported or removed
	if o := (&IncrementalTracker{state: s2}).CheckOrphans(); len(o) != 0 {
		t.Fatalf("unexpected orphans %v", o)
	}
}

func TestMapSequencePairs(t *testing.T) {
	src := []option.Table{{Schema: "public", Name: "a"}, {Schema: "public", Name: "b"}, {Schema: "s1", Name: "c"}}
	dst := []option.Table{{Schema: "public", Name: "a"}, {Schema: "public", Name: "b"}, {Schema: "d1", Name: "c"}}
	tableSeqs := []tableSequence{
		{TableSchema: "public", TableName: "a", SeqSchema: "public", SeqName: "a_id_seq"},
		// shared by two tables, must appear once
		{TableSchema: "public", TableName: "b", SeqSchema: "public", SeqName: "shared_seq"},
		{TableSchema: "public", TableName: "a", SeqSchema: "public", SeqName: "shared_seq"},
		// follows the schema of its table
		{TableSchema: "s1", TableName: "c", SeqSchema: "s1", SeqName: "c_id_seq"},
		// in another copied schema: follows that schema's mapping
		{TableSchema: "public", TableName: "b", SeqSchema: "s1", SeqName: "other_seq"},
		// in a schema that isn't copied: same schema
		{TableSchema: "public", TableName: "b", SeqSchema: "ext", SeqName: "ext_seq"},
		// table not copied
		{TableSchema: "public", TableName: "not_copied", SeqSchema: "public", SeqName: "nc_seq"},
	}

	// sequence of a partition root whose leaves are copied into another schema
	src = append(src, option.Table{Schema: "public", Name: "p_1"})
	dst = append(dst, option.Table{Schema: "d2", Name: "p_1"})
	tableSeqs = append(tableSeqs, tableSequence{TableSchema: "public", TableName: "p", SeqSchema: "public", SeqName: "p_id_seq"})
	leafToRoot := map[string]string{"public.p_1": "public.p"}

	got := mapSequencePairs(tableSeqs, nil, src, dst, leafToRoot, sequenceScope{})
	want := []sequencePair{
		{"ext.ext_seq", "ext.ext_seq"},
		{"public.a_id_seq", "public.a_id_seq"},
		{"public.p_id_seq", "d2.p_id_seq"},
		{"public.shared_seq", "public.shared_seq"},
		{"s1.c_id_seq", "d1.c_id_seq"},
		{"s1.other_seq", "d1.other_seq"},
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	schemaSeqs := []schemaSequence{{Schema: "public", Name: "standalone"}, {Schema: "s1", Name: "x"},
		{Schema: "ext", Name: "y"}, {Schema: "counters", Name: "ticket_seq"}}

	// --full/--dbname: all sequences, also of schemas without copied tables
	got = mapSequencePairs(nil, schemaSeqs, src, dst, nil, sequenceScope{allSchemas: true})
	want = []sequencePair{{"counters.ticket_seq", "counters.ticket_seq"}, {"ext.y", "ext.y"},
		{"public.standalone", "public.standalone"}, {"s1.x", "d1.x"}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	// --schema: the sequences of the selected schemas, also of a schema
	// without copied tables, mapped by the options
	scope := sequenceScope{schemas: map[string]string{"public": "public", "s1": "d1", "counters": "dc"}}
	got = mapSequencePairs(nil, schemaSeqs, src, dst, nil, scope)
	want = []sequencePair{{"counters.ticket_seq", "dc.ticket_seq"}, {"public.standalone", "public.standalone"},
		{"s1.x", "d1.x"}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	// a table sequence in a selected schema without copied tables follows the
	// schema mapping of the options
	tableSeqs = []tableSequence{{TableSchema: "public", TableName: "a", SeqSchema: "counters", SeqName: "a_seq"}}
	got = mapSequencePairs(tableSeqs, nil, src, dst, nil, scope)
	want = []sequencePair{{"counters.a_seq", "dc.a_seq"}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestBuildDestSignatures(t *testing.T) {
	heapRels := []relationInfo{
		{Schema: "public", Name: "h", Oid: 1, Relfilenode: 11, Storage: storageHeap, LastDDL: "ignored"},
		{Schema: "public", Name: "h_failed", Oid: 2, Relfilenode: 22, Storage: storageHeap},
	}
	out := newSourceSignatures()
	buildDestHeapSignatures(heapRels, []destHeapSize{{Oid: 1, Size: 32768}}, out)
	// neither relfilenode (compared separately) nor DDL time are part of it
	if out.sigs["public.h"] != "heap|32768" {
		t.Fatalf("unexpected heap signature %q", out.sigs["public.h"])
	}
	if out.undetected["public.h_failed"] != detectFailed {
		t.Fatalf("heap table without size must be marked as failed")
	}

	aoRels := []relationInfo{
		{Schema: "public", Name: "ao", Oid: 3, Relfilenode: 33, Storage: storageAORow, LastDDL: "ignored"},
		{Schema: "public", Name: "co", Oid: 4, Relfilenode: 44, Storage: storageAOColumn},
		{Schema: "public", Name: "ao_failed", Oid: 5, Relfilenode: 55, Storage: storageAORow},
	}
	buildDestAOSignatures(aoRels, []aoStat{{Oid: 3, Modcount: 3}, {Oid: 4, Modcount: 0}}, out)
	if out.sigs["public.ao"] != "ao_row|3" || out.sigs["public.co"] != "ao_column|0" {
		t.Fatalf("unexpected AO signatures %v", out.sigs)
	}
	if out.undetected["public.ao_failed"] != detectFailed {
		t.Fatalf("AO table without modcount must be marked as failed")
	}

	if got := destOtherSignature(relationInfo{Storage: "pax"}); got != "other|pax" {
		t.Fatalf("unexpected signature %q", got)
	}
}

func TestParseSizeSetting(t *testing.T) {
	cases := map[string]int64{
		"1GB":   1024 * 1024 * 1024,
		"512MB": 512 * 1024 * 1024,
		"8kB":   8192,
		"2TB":   2 * 1024 * 1024 * 1024 * 1024,
		"4096":  4096,
	}
	for in, want := range cases {
		got, err := parseSizeSetting(in)
		if err != nil || got != want {
			t.Fatalf("parseSizeSetting(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := parseSizeSetting("abc"); err == nil {
		t.Fatalf("expected error")
	}
}

func TestIncrementalStateFilePath(t *testing.T) {
	got := IncrementalStateFilePath("/data/state", "src host", 5432, "db/1", "10.0.0.1", 6000, "db 2")
	want := "/data/state/cbcopy_incremental_src_host_5432_db_1_to_10.0.0.1_6000_db_2.state"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func newIncrementalFlags(set map[string]string) *pflag.FlagSet {
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	flags.Bool(option.INCREMENTAL, false, "")
	flags.String(option.INCREMENTAL_STATE_DIR, "", "")
	flags.Bool(option.INCREMENTAL_STRICT, false, "")
	flags.Bool(option.METADATA_ONLY, false, "")
	flags.Bool(option.GLOBAL_METADATA_ONLY, false, "")
	flags.Bool(option.WITH_GLOBAL_METADATA, false, "")
	flags.Int(option.METADATA_JOBS, 2, "")
	flags.Bool(option.APPEND, false, "")
	flags.Bool(option.SKIP_EXISTING, false, "")
	flags.Bool(option.TRUNCATE, false, "")
	flags.Bool(option.DATA_ONLY, false, "")
	flags.String(option.OWNER_MAPPING_FILE, "", "")
	flags.String(option.DEST_TABLESPACE, "", "")
	flags.String(option.TABLESPACE_MAPPING_FILE, "", "")
	for k, v := range set {
		_ = flags.Set(k, v)
	}
	return flags
}

func TestIncrementalValidator(t *testing.T) {
	cases := []struct {
		name    string
		set     map[string]string
		wantErr string
	}{
		{"not used", map[string]string{}, ""},
		{"incremental only", map[string]string{option.INCREMENTAL: "true"}, ""},
		{"with truncate and data-only", map[string]string{option.INCREMENTAL: "true", option.TRUNCATE: "true", option.DATA_ONLY: "true"}, ""},
		{"with state dir", map[string]string{option.INCREMENTAL: "true", option.INCREMENTAL_STATE_DIR: "/tmp"}, ""},
		{"state dir without incremental", map[string]string{option.INCREMENTAL_STATE_DIR: "/tmp"}, "requires option \"incremental\""},
		{"with strict", map[string]string{option.INCREMENTAL: "true", option.INCREMENTAL_STRICT: "true"}, ""},
		{"strict without incremental", map[string]string{option.INCREMENTAL_STRICT: "true"}, "\"incremental-strict\" requires option \"incremental\""},
		{"with append", map[string]string{option.INCREMENTAL: "true", option.APPEND: "true"}, "incremental, append"},
		{"with skip-existing", map[string]string{option.INCREMENTAL: "true", option.SKIP_EXISTING: "true"}, "incremental, skip-existing"},
		{"with metadata-only", map[string]string{option.INCREMENTAL: "true", option.METADATA_ONLY: "true"}, "incremental, metadata-only"},
		{"with metadata-jobs", map[string]string{option.INCREMENTAL: "true", option.METADATA_JOBS: "4"}, "incremental, metadata-jobs"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := NewIncrementalValidator(newIncrementalFlags(tc.set)).Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}
