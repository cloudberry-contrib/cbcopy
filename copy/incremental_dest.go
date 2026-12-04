package copy

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/apache/cloudberry-go-libs/gplog"
	"github.com/cloudberry-contrib/cbcopy/internal/dbconn"
	"github.com/cloudberry-contrib/cbcopy/option"
	"github.com/cloudberry-contrib/cbcopy/utils"
)

/*
Change detection on the destination

A table is skipped only if its destination table is still in the state the
last copy left it in. Besides the relfilenode (which detects TRUNCATE and
recreated tables) a "destination signature" is recorded after the copy and
compared at the start of the next run.

The destination signature is recorded again after every copy, so it must not
change on its own after the copy (e.g. because hint bits are written back
when the table is read for the first time); otherwise the table would be
copied in every run. That rules out the file mtime used on the source:

  * append-optimized tables: the sum of modcount of all segment files. Every
    INSERT, UPDATE and DELETE increases it, so every change is detected.
  * heap tables: the size of the table. It only detects changes that grow the
    table; a DELETE, or an INSERT/UPDATE that fits into the free space of the
    existing pages, is NOT detected. Heap destination tables must therefore
    be treated as read-only between the incremental runs.
  * other tables: a constant, i.e. only the relfilenode is compared.

The signature is captured by the same function both at the start of a run and
after the commit of a copy, so an untouched table gives identical strings.
*/

type destHeapSize struct {
	Oid  int64
	Size int64
}

// collectDestState captures the relfilenodes and signatures of the
// destination tables of the run.
func (t *IncrementalTracker) collectDestState(conn *dbconn.DBConn, destTables []option.Table) {
	rels, err := getRelationInfos(conn, "")
	if err != nil {
		gplog.Warn("[incremental] Failed to get the tables of the destination database: %v, all tables will be copied", err)
		for _, d := range destTables {
			t.destFailed = append(t.destFailed, d.Schema+"."+d.Name)
		}
		return
	}

	wanted := make(map[string]bool, len(destTables))
	for _, d := range destTables {
		wanted[d.Schema+"."+d.Name] = true
	}

	t.destExisting = make(map[string]bool, len(rels))
	selected := make([]relationInfo, 0, len(destTables))
	for _, r := range rels {
		fqn := r.Schema + "." + r.Name
		t.destExisting[fqn] = true
		if r.Relkind != "r" {
			continue
		}
		t.destRelfilenodes[fqn] = strconv.FormatInt(r.Relfilenode, 10)
		if wanted[fqn] {
			selected = append(selected, r)
		}
	}

	sigs := collectDestSignatures(conn, selected)
	t.destSignatures = sigs.sigs
	t.destFailed = sigs.byStatus(detectFailed)
}

// captureDestTable returns the relfilenode and the signature of a single
// destination table.
func captureDestTable(conn *dbconn.DBConn, workerID int, destFQN string) (string, string, error) {
	rels, err := getRelationInfos(conn,
		fmt.Sprintf("AND c.oid = '%s'::regclass", utils.EscapeSingleQuotes(destFQN)), workerID)
	if err != nil {
		return "", "", err
	}
	if len(rels) != 1 {
		return "", "", fmt.Errorf("unexpected number of rows: %v", len(rels))
	}
	rel := strconv.FormatInt(rels[0].Relfilenode, 10)

	sigs := collectDestSignatures(conn, rels, workerID)
	sig, ok := sigs.sigs[rels[0].Schema+"."+rels[0].Name]
	if !ok {
		return rel, "", fmt.Errorf("failed to capture the change signature")
	}
	return rel, sig, nil
}

// collectDestSignatures returns the destination signatures of rels. Tables
// whose signature couldn't be captured are marked as failed.
func collectDestSignatures(conn *dbconn.DBConn, rels []relationInfo, whichConn ...int) *sourceSignatures {
	out := newSourceSignatures()
	heapRels := make([]relationInfo, 0)
	aoRels := make([]relationInfo, 0)
	for _, r := range rels {
		fqn := r.Schema + "." + r.Name
		switch r.Storage {
		case storageHeap:
			heapRels = append(heapRels, r)
		case storageAORow, storageAOColumn:
			if r.SegTable == "" {
				gplog.Verbose("[incremental] Destination AO table \"%v\" has no aoseg table", fqn)
				out.fail(fqn, detectFailed)
				continue
			}
			aoRels = append(aoRels, r)
		default:
			out.set(fqn, destOtherSignature(r))
		}
	}

	collectInBatches("destination heap", heapRels, incrementalHeapBatchSize, out,
		func(batch []relationInfo) ([]destHeapSize, error) {
			return queryDestHeapSizes(conn, batch, whichConn...)
		},
		func(batch []relationInfo, sizes []destHeapSize) {
			buildDestHeapSignatures(batch, sizes, out)
		})
	collectInBatches("destination AO", aoRels, incrementalAOBatchSize, out,
		func(batch []relationInfo) ([]aoStat, error) {
			return queryAOModcounts(conn, batch, whichConn...)
		},
		func(batch []relationInfo, stats []aoStat) {
			buildDestAOSignatures(batch, stats, out)
		})
	return out
}

func destOtherSignature(r relationInfo) string {
	return fmt.Sprintf("other|%s", r.Storage)
}

// queryDestHeapSizes returns the size of the main fork of the given tables,
// summed up over all segments.
func queryDestHeapSizes(conn *dbconn.DBConn, rels []relationInfo, whichConn ...int) ([]destHeapSize, error) {
	oids := make([]string, 0, len(rels))
	for _, r := range rels {
		oids = append(oids, strconv.FormatInt(r.Oid, 10))
	}
	q := fmt.Sprintf(`SELECT c.oid::bigint AS oid, pg_relation_size(c.oid)::bigint AS size
	FROM pg_class c WHERE c.oid IN (%s)`, strings.Join(oids, ","))
	gplog.Debug("[incremental] queryDestHeapSizes, query is %v", q)
	sizes := make([]destHeapSize, 0, len(rels))
	err := conn.Select(&sizes, q, whichConn...)
	return sizes, err
}

func buildDestHeapSignatures(rels []relationInfo, sizes []destHeapSize, out *sourceSignatures) {
	bySize := make(map[int64]int64, len(sizes))
	for _, s := range sizes {
		bySize[s.Oid] = s.Size
	}
	for _, r := range rels {
		fqn := r.Schema + "." + r.Name
		size, ok := bySize[r.Oid]
		if !ok {
			out.fail(fqn, detectFailed)
			continue
		}
		out.set(fqn, fmt.Sprintf("heap|%d", size))
	}
}

func buildDestAOSignatures(rels []relationInfo, stats []aoStat, out *sourceSignatures) {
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
		out.set(fqn, fmt.Sprintf("%s|%d", r.Storage, mc))
	}
}
