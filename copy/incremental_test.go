package copy

import (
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

func TestIsPairUnchanged(t *testing.T) {
	e := incrementalStateEntry{SrcSignature: "sig", DestRelfilenode: "100"}
	cases := []struct {
		name     string
		entry    incrementalStateEntry
		sig, rel string
		want     bool
	}{
		{"same", e, "sig", "100", true},
		{"source changed", e, "sig2", "100", false},
		{"source signature unknown", e, "", "100", false},
		{"recorded signature unknown", incrementalStateEntry{DestRelfilenode: "100"}, "", "100", false},
		{"dest truncated or recreated", e, "sig", "101", false},
		{"dest missing", e, "sig", "", false},
		{"recorded dest unknown", incrementalStateEntry{SrcSignature: "sig"}, "sig", "100", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isPairUnchanged(tc.entry, tc.sig, tc.rel); got != tc.want {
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
		{SrcTable: "public.same", DestTable: "public.same", SrcSignature: "s1", DestRelfilenode: "1"},
		{SrcTable: "public.changed", DestTable: "public.changed", SrcSignature: "s2", DestRelfilenode: "2"},
		{SrcTable: "public.renamed", DestTable: "public.old_target", SrcSignature: "s3", DestRelfilenode: "3"},
	} {
		if err := s.Record(e); err != nil {
			t.Fatal(err)
		}
	}

	tracker := &IncrementalTracker{
		state: s,
		srcSignatures: map[string]string{
			"public.same":    "s1",
			"public.changed": "s2-new",
			"public.renamed": "s3",
			"public.new":     "s4",
		},
		destRelfilenodes: map[string]string{
			"public.same":       "1",
			"public.changed":    "2",
			"public.new_target": "3",
			"public.new":        "4",
		},
	}

	src := []option.Table{{Schema: "public", Name: "same"}, {Schema: "public", Name: "changed"},
		{Schema: "public", Name: "renamed"}, {Schema: "public", Name: "new"}}
	dst := []option.Table{{Schema: "public", Name: "same"}, {Schema: "public", Name: "changed"},
		{Schema: "public", Name: "new_target"}, {Schema: "public", Name: "new"}}

	keptSrc, keptDst := tracker.Filter(src, dst)
	if len(keptSrc) != 3 || len(keptDst) != 3 {
		t.Fatalf("expected 3 kept pairs, got %v / %v", keptSrc, keptDst)
	}
	for i, want := range []string{"changed", "renamed", "new"} {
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
		{Schema: "public", Name: "stable", Oid: 1, Relfilenode: 11},
		{Schema: "public", Name: "unstable", Oid: 2, Relfilenode: 22},
		{Schema: "public", Name: "missing", Oid: 3, Relfilenode: 33},
		{Schema: "public", Name: "nofiles", Oid: 4, Relfilenode: 44},
		{Schema: "public", Name: "on_coordinator", Oid: 5, Relfilenode: 55},
		{Schema: "public", Name: "subquery_on_coordinator", Oid: 6, Relfilenode: 66},
		{Schema: "public", Name: "file_missing", Oid: 7, Relfilenode: 77},
		{Schema: "public", Name: "file_out_of_order", Oid: 8, Relfilenode: 88},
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

	sigs := buildHeapSignatures(rels, stats, segSize)
	want := "heap|11|0:100:16384:0@1000,1@1500;1:101:8192:0@1000"
	if sigs["public.stable"] != want {
		t.Fatalf("got %q, want %q", sigs["public.stable"], want)
	}
	for _, r := range rels[1:] {
		name := r.Schema + "." + r.Name
		if _, ok := sigs[name]; ok {
			t.Fatalf("table %v must not have a signature", name)
		}
	}

	// reversed input order must give the same signature
	reversed := []heapSegmentStat{stats[1], stats[0]}
	if got := buildHeapSignatures(rels[:1], reversed, segSize)["public.stable"]; got != want {
		t.Fatalf("signature depends on segment order: %q", got)
	}
}

func TestBuildAOSignatures(t *testing.T) {
	rels := []relationInfo{
		{Schema: "public", Name: "ao", Oid: 1, Relfilenode: 11, Storage: storageAORow, LastDDL: "2026-01-01 00:00:00+08"},
		{Schema: "public", Name: "co", Oid: 2, Relfilenode: 22, Storage: storageAOColumn},
		{Schema: "public", Name: "failed", Oid: 3, Relfilenode: 33, Storage: storageAORow},
	}
	sigs := buildAOSignatures(rels, []aoStat{{Oid: 1, Modcount: 5}, {Oid: 2, Modcount: 0}})
	if sigs["public.ao"] != "ao_row|11|5|2026-01-01 00:00:00+08" {
		t.Fatalf("unexpected signature %q", sigs["public.ao"])
	}
	if sigs["public.co"] != "ao_column|22|0|" {
		t.Fatalf("unexpected signature %q", sigs["public.co"])
	}
	if _, ok := sigs["public.failed"]; ok {
		t.Fatalf("table without modcount must not have a signature")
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
