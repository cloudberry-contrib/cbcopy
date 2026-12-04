package copy

import (
	"fmt"
	"sort"
	"strings"

	"github.com/apache/cloudberry-go-libs/gplog"
	"github.com/cloudberry-contrib/cbcopy/internal/dbconn"
	"github.com/cloudberry-contrib/cbcopy/option"
	"github.com/cloudberry-contrib/cbcopy/utils"
)

/*
Sequence values in incremental mode

--incremental implies --data-only, so the sequences are created (and their
values set) only once, by the run that copied the table definitions. The
incremental runs therefore synchronize the current value of the sequences
used by the copied tables after the data copy, otherwise the destination
sequences would still have their old values after the cut-over and new rows
would get duplicate keys.

The synchronized sequences are:
  * sequences owned by a column (SERIAL, OWNED BY, identity columns) or used
    in a column default of a copied table, in every copy mode;
  * in --full and --dbname mode additionally all other sequences of the
    database, in --schema mode all other sequences of the selected schemas,
    also of the schemas that contain no copied table.

A sequence that belongs to the root of a partitioned table belongs to all its
copied leaves. The destination sequence has the same name; its schema is the
schema of the destination table if the sequence is in the schema of its source
table,
otherwise the destination schema of the sequence's schema (as selected with
--dest-schema or --schema-mapping-file, or derived from the copied tables), or
the same schema if there is none.
*/

const incrementalSequenceBatchSize = 100

// sequencePair is a source sequence and its destination sequence (FQNs with
// quoted identifiers).
type sequencePair struct {
	Src  string
	Dest string
}

// tableSequence is a sequence that belongs to a table.
type tableSequence struct {
	TableSchema string
	TableName   string
	SeqSchema   string
	SeqName     string
}

// schemaSequence is a sequence of the source database.
type schemaSequence struct {
	Schema string
	Name   string
}

const userSchemaFilter = `n.nspname NOT IN ('gpexpand', 'pg_bitmapindex', 'information_schema', 'gp_toolkit', 'pg_catalog', 'pg_aoseg', 'pg_toast', 'pg_ext_aux')
		AND n.nspname NOT LIKE 'pg_temp_%'`

// sequenceScope selects the sequences that are synchronized in addition to the
// sequences of the copied tables. The zero value (--include-table mode) selects
// none.
type sequenceScope struct {
	// allSchemas selects the sequences of all user schemas (--full, --dbname).
	allSchemas bool
	// schemas maps the selected source schemas to their destination schemas
	// (--schema, --schema-mapping-file), as quoted identifiers.
	schemas map[string]string
}

func (s sequenceScope) empty() bool {
	return !s.allSchemas && len(s.schemas) == 0
}

// incrementalSequenceScope returns the sequence scope of the copy mode. The
// schema names of the options are quoted with conn.
func incrementalSequenceScope(conn *dbconn.DBConn) sequenceScope {
	switch config.GetCopyMode() {
	case option.CopyModeTable:
		return sequenceScope{}
	case option.CopyModeSchema:
		srcSchemas := config.GetSourceSchemas()
		destSchemas := config.GetDestSchemas()
		schemas := make(map[string]string, len(srcSchemas))
		for i, s := range srcSchemas {
			d := s.Schema
			if i < len(destSchemas) {
				d = destSchemas[i].Schema
			}
			schemas[utils.QuoteIdent(conn, s.Schema)] = utils.QuoteIdent(conn, d)
		}
		return sequenceScope{schemas: schemas}
	default:
		return sequenceScope{allSchemas: true}
	}
}

// collectSequencePairs returns the sequences to synchronize for the copied
// table pairs src/dst. leafToRoot maps the FQN of a partition leaf to the FQN
// of its root on the source. The sequences selected by scope are included as
// well, also those of schemas that contain no copied table.
func collectSequencePairs(conn *dbconn.DBConn, src, dst []option.Table, leafToRoot map[string]string,
	scope sequenceScope) ([]sequencePair, error) {
	query := `
	SELECT quote_ident(tn.nspname) AS tableschema, quote_ident(t.relname) AS tablename,
		quote_ident(sn.nspname) AS seqschema, quote_ident(s.relname) AS seqname
	FROM pg_depend d
		JOIN pg_class s ON s.oid = d.objid AND s.relkind = 'S'
		JOIN pg_namespace sn ON sn.oid = s.relnamespace
		JOIN pg_class t ON t.oid = d.refobjid
		JOIN pg_namespace tn ON tn.oid = t.relnamespace
	WHERE d.classid = 'pg_class'::regclass AND d.refclassid = 'pg_class'::regclass AND d.deptype IN ('a', 'i')
	UNION
	SELECT quote_ident(tn.nspname), quote_ident(t.relname), quote_ident(sn.nspname), quote_ident(s.relname)
	FROM pg_depend d
		JOIN pg_attrdef ad ON ad.oid = d.objid
		JOIN pg_class s ON s.oid = d.refobjid AND s.relkind = 'S'
		JOIN pg_namespace sn ON sn.oid = s.relnamespace
		JOIN pg_class t ON t.oid = ad.adrelid
		JOIN pg_namespace tn ON tn.oid = t.relnamespace
	WHERE d.classid = 'pg_attrdef'::regclass AND d.refclassid = 'pg_class'::regclass`
	gplog.Debug("[incremental] collectSequencePairs, query is %v", query)
	tableSeqs := make([]tableSequence, 0)
	if err := conn.Select(&tableSeqs, query); err != nil {
		return nil, err
	}

	schemaSeqs := make([]schemaSequence, 0)
	if !scope.empty() {
		query = `
		SELECT quote_ident(n.nspname) AS schema, quote_ident(c.relname) AS name
		FROM pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid
		WHERE c.relkind = 'S' AND ` + userSchemaFilter
		gplog.Debug("[incremental] collectSequencePairs, query is %v", query)
		if err := conn.Select(&schemaSeqs, query); err != nil {
			return nil, err
		}
	}

	return mapSequencePairs(tableSeqs, schemaSeqs, src, dst, leafToRoot, scope), nil
}

// mapSequencePairs maps the sequences of the copied tables and the sequences
// selected by scope to their destination sequences.
func mapSequencePairs(tableSeqs []tableSequence, schemaSeqs []schemaSequence, src, dst []option.Table,
	leafToRoot map[string]string, scope sequenceScope) []sequencePair {
	destOfTable := make(map[string]option.Table, len(src))
	// The schema mapping of the options takes precedence over the mapping
	// derived from the copied tables.
	schemaMap := make(map[string]string, len(scope.schemas))
	for s, d := range scope.schemas {
		schemaMap[s] = d
	}
	for i := range src {
		destOfTable[src[i].Schema+"."+src[i].Name] = dst[i]
		if _, ok := schemaMap[src[i].Schema]; !ok {
			schemaMap[src[i].Schema] = dst[i].Schema
		}
	}
	// The root of a partitioned table isn't in src, only its leaves are. A
	// sequence of the root (OWNED BY, identity column) follows the
	// destination schema of the first copied leaf.
	for i := range src {
		root, ok := leafToRoot[src[i].Schema+"."+src[i].Name]
		if !ok {
			continue
		}
		if _, ok := destOfTable[root]; !ok {
			destOfTable[root] = dst[i]
		}
	}

	seen := make(map[sequencePair]bool)
	result := make([]sequencePair, 0)
	add := func(p sequencePair) {
		if !seen[p] {
			seen[p] = true
			result = append(result, p)
		}
	}

	for _, ts := range tableSeqs {
		d, ok := destOfTable[ts.TableSchema+"."+ts.TableName]
		if !ok {
			continue
		}
		destSchema := ts.SeqSchema
		if ts.SeqSchema == ts.TableSchema {
			destSchema = d.Schema
		} else if m, ok := schemaMap[ts.SeqSchema]; ok {
			destSchema = m
		}
		add(sequencePair{Src: ts.SeqSchema + "." + ts.SeqName, Dest: destSchema + "." + ts.SeqName})
	}
	for _, s := range schemaSeqs {
		if m, ok := schemaMap[s.Schema]; ok {
			add(sequencePair{Src: s.Schema + "." + s.Name, Dest: m + "." + s.Name})
		} else if scope.allSchemas {
			add(sequencePair{Src: s.Schema + "." + s.Name, Dest: s.Schema + "." + s.Name})
		}
	}

	sort.Slice(result, func(i, j int) bool {
		if result[i].Src != result[j].Src {
			return result[i].Src < result[j].Src
		}
		return result[i].Dest < result[j].Dest
	})
	return result
}

type sequenceValue struct {
	Name      string
	LastValue int64
	IsCalled  bool
}

// readSequenceValues reads the current values of the given source sequences.
// Sequences whose value couldn't be read are missing from the result.
func readSequenceValues(conn *dbconn.DBConn, seqs []string) map[string]sequenceValue {
	result := make(map[string]sequenceValue, len(seqs))
	query := func(batch []string) error {
		subQueries := make([]string, 0, len(batch))
		for _, s := range batch {
			subQueries = append(subQueries, fmt.Sprintf(
				"SELECT '%s'::text AS name, last_value::bigint AS lastvalue, is_called AS iscalled FROM %s",
				utils.EscapeSingleQuotes(s), s))
		}
		values := make([]sequenceValue, 0, len(batch))
		if err := conn.Select(&values, strings.Join(subQueries, "\nUNION ALL\n")); err != nil {
			return err
		}
		for _, v := range values {
			result[v.Name] = v
		}
		return nil
	}

	for start := 0; start < len(seqs); start += incrementalSequenceBatchSize {
		end := start + incrementalSequenceBatchSize
		if end > len(seqs) {
			end = len(seqs)
		}
		batch := seqs[start:end]
		if err := query(batch); err == nil || len(batch) == 1 {
			if err != nil {
				gplog.Verbose("[incremental] Failed to read the value of sequence \"%v\": %v", batch[0], err)
			}
			continue
		}
		for _, s := range batch {
			if err := query([]string{s}); err != nil {
				gplog.Verbose("[incremental] Failed to read the value of sequence \"%v\": %v", s, err)
			}
		}
	}
	return result
}

func getDestSequences(conn *dbconn.DBConn) (map[string]bool, error) {
	query := `
	SELECT quote_ident(n.nspname) AS schema, quote_ident(c.relname) AS name
	FROM pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid
	WHERE c.relkind = 'S' AND ` + userSchemaFilter
	seqs := make([]schemaSequence, 0)
	if err := conn.Select(&seqs, query); err != nil {
		return nil, err
	}
	result := make(map[string]bool, len(seqs))
	for _, s := range seqs {
		result[s.Schema+"."+s.Name] = true
	}
	return result, nil
}

// SyncSequences sets the destination sequences to the current values of their
// source sequences. It must be called after the data copy, when the
// connections are no longer used by the copy workers.
func (t *IncrementalTracker) SyncSequences(srcConn, destConn *dbconn.DBConn) {
	if len(t.sequences) == 0 {
		return
	}
	gplog.Info("[incremental] Synchronizing the values of %v sequences...", len(t.sequences))

	destSeqs, err := getDestSequences(destConn)
	if err != nil {
		gplog.Error("[incremental] Failed to get the sequences of the destination database: %v, "+
			"sequence values are not synchronized", err)
		return
	}

	srcNames := make([]string, 0, len(t.sequences))
	seenSrc := make(map[string]bool)
	for _, p := range t.sequences {
		if !seenSrc[p.Src] && destSeqs[p.Dest] {
			seenSrc[p.Src] = true
			srcNames = append(srcNames, p.Src)
		}
	}
	values := readSequenceValues(srcConn, srcNames)

	missing := make([]string, 0)
	failed := make([]string, 0)
	synced := 0
	for _, p := range t.sequences {
		if !destSeqs[p.Dest] {
			missing = append(missing, p.Dest)
			continue
		}
		v, ok := values[p.Src]
		if !ok {
			failed = append(failed, p.Src)
			continue
		}
		query := fmt.Sprintf("SELECT pg_catalog.setval('%s', %d, %v)", utils.EscapeSingleQuotes(p.Dest), v.LastValue, v.IsCalled)
		gplog.Debug("[incremental] %v", query)
		if _, err := destConn.Exec(query); err != nil {
			gplog.Verbose("[incremental] Failed to set the value of sequence \"%v\": %v", p.Dest, err)
			failed = append(failed, p.Dest)
			continue
		}
		synced++
	}

	gplog.Info("[incremental] Synchronized the values of %v of %v sequences", synced, len(t.sequences))
	if len(missing) > 0 {
		gplog.Error("[incremental] %v sequences don't exist on the destination database and were not synchronized "+
			"(create them first, e.g. with --metadata-only): %v",
			len(missing), abbreviateList(missing, 20))
	}
	if len(failed) > 0 {
		gplog.Error("[incremental] Failed to synchronize the values of %v sequences: %v",
			len(failed), abbreviateList(failed, 20))
	}
}
