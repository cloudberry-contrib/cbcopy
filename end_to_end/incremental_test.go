package end_to_end_test

import (
	"os"
	"strconv"
	"strings"

	"github.com/cloudberry-contrib/cbcopy/internal/dbconn"
	"github.com/cloudberry-contrib/cbcopy/internal/testhelper"
	"github.com/cloudberry-contrib/cbcopy/testutils"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("--incremental migration tests", func() {
	BeforeEach(func() {
		end_to_end_setup()
	})
	AfterEach(func() {
		end_to_end_teardown()
	})

	It("copies only the tables changed since the last incremental copy", func() {
		srcTestConn := testutils.SetupTestDbConn("source_db")
		destTestConn := testutils.SetupTestDbConn("target_db")
		tables := []string{"inc_heap_same", "inc_heap_upd", "inc_heap_empty", "inc_ao", "inc_co", "inc_ao_trunc"}
		stateDir, err := os.MkdirTemp("", "cbcopy_incremental")
		Expect(err).ToNot(HaveOccurred())
		defer func() {
			for _, t := range tables {
				testhelper.AssertQueryRuns(srcTestConn, "DROP TABLE IF EXISTS public."+t)
				testhelper.AssertQueryRuns(destTestConn, "DROP TABLE IF EXISTS public."+t)
			}
			srcTestConn.Close()
			destTestConn.Close()
			os.RemoveAll(stateDir)
		}()

		ddl := map[string]string{
			"inc_heap_same":  "CREATE TABLE public.inc_heap_same (i int)",
			"inc_heap_upd":   "CREATE TABLE public.inc_heap_upd (i int)",
			"inc_heap_empty": "CREATE TABLE public.inc_heap_empty (i int)",
			"inc_ao":         "CREATE TABLE public.inc_ao (i int) WITH (appendonly=true)",
			"inc_co":         "CREATE TABLE public.inc_co (i int) WITH (appendonly=true, orientation=column)",
			"inc_ao_trunc":   "CREATE TABLE public.inc_ao_trunc (i int) WITH (appendonly=true)",
		}
		includes := make([]string, 0, len(tables))
		for _, t := range tables {
			testhelper.AssertQueryRuns(srcTestConn, ddl[t])
			testhelper.AssertQueryRuns(destTestConn, ddl[t])
			testhelper.AssertQueryRuns(srcTestConn, "INSERT INTO public."+t+" SELECT generate_series(1,100)")
			// set the hint bits before the first copy, see below
			testhelper.AssertQueryRuns(srcTestConn, "VACUUM public."+t)
			includes = append(includes, "source_db.public."+t)
		}

		runIncremental := func() string {
			return string(cbcopy(cbcopyPath,
				"--source-host", sourceConn.Host,
				"--source-port", strconv.Itoa(sourceConn.Port),
				"--source-user", sourceConn.User,
				"--dest-host", destConn.Host,
				"--dest-port", strconv.Itoa(destConn.Port),
				"--dest-user", destConn.User,
				"--include-table", strings.Join(includes, ","),
				"--dest-dbname", "target_db",
				"--incremental",
				"--incremental-state-dir", stateDir))
		}

		// first run: everything is copied
		output := runIncremental()
		Expect(output).To(ContainSubstring("6 of 6 tables changed or never copied"))
		assertDataRestored(destTestConn, map[string]int{
			"public.inc_heap_same": 100, "public.inc_heap_upd": 100, "public.inc_heap_empty": 100,
			"public.inc_ao": 100, "public.inc_co": 100, "public.inc_ao_trunc": 100,
		})

		// A skipped table keeps the relfilenode of its destination table,
		// every copy truncates it and gets a new one.
		relfilenodes := func() map[string]string {
			result := make(map[string]string)
			for _, t := range tables {
				result[t] = destRelfilenode(destTestConn, "public."+t)
			}
			return result
		}
		assertSkipped := func(before map[string]string, skipped ...string) {
			after := relfilenodes()
			for _, t := range tables {
				isSkipped := false
				for _, s := range skipped {
					isSkipped = isSkipped || s == t
				}
				if isSkipped {
					Expect(after[t]).To(Equal(before[t]), "table %v must be skipped", t)
				} else {
					Expect(after[t]).ToNot(Equal(before[t]), "table %v must be copied", t)
				}
			}
		}

		testhelper.AssertQueryRuns(srcTestConn, "UPDATE public.inc_heap_upd SET i = -i WHERE i <= 10")
		testhelper.AssertQueryRuns(srcTestConn, "DELETE FROM public.inc_heap_empty")
		testhelper.AssertQueryRuns(srcTestConn, "DELETE FROM public.inc_co WHERE i <= 10")
		// same modcount as before the truncate, detected by relfilenode/DDL time
		testhelper.AssertQueryRuns(srcTestConn, "TRUNCATE public.inc_ao_trunc")
		testhelper.AssertQueryRuns(srcTestConn, "INSERT INTO public.inc_ao_trunc SELECT generate_series(1,50)")
		// set the hint bits now, so that reading the tables during the copy
		// doesn't dirty their pages (which would make the next run copy them
		// again)
		for _, t := range tables {
			testhelper.AssertQueryRuns(srcTestConn, "VACUUM public."+t)
		}

		before := relfilenodes()
		runIncremental()
		assertSkipped(before, "inc_heap_same", "inc_ao")
		assertDataRestored(destTestConn, map[string]int{
			"public.inc_heap_same":  100,
			"public.inc_ao":         100,
			"public.inc_heap_upd":   100,
			"public.inc_heap_empty": 0,
			"public.inc_co":         90,
			"public.inc_ao_trunc":   50,
		})
		Expect(dbconn.MustSelectString(destTestConn, "SELECT count(*) AS string FROM public.inc_heap_upd WHERE i < 0")).To(Equal("10"))

		// changes on the destination: a truncated table, a DELETE on AO and
		// AOCO tables and an INSERT that grows a heap table are copied again
		testhelper.AssertQueryRuns(destTestConn, "TRUNCATE public.inc_heap_same")
		testhelper.AssertQueryRuns(destTestConn, "DELETE FROM public.inc_ao WHERE i <= 10")
		testhelper.AssertQueryRuns(destTestConn, "INSERT INTO public.inc_co VALUES (0)")
		testhelper.AssertQueryRuns(destTestConn, "INSERT INTO public.inc_heap_upd SELECT generate_series(1,100000)")
		before = relfilenodes()
		output = runIncremental()
		Expect(output).To(ContainSubstring("destination tables were changed since the last copy"))
		assertSkipped(before, "inc_heap_empty", "inc_ao_trunc")
		assertDataRestored(destTestConn, map[string]int{
			"public.inc_heap_same": 100,
			"public.inc_ao":        100,
			"public.inc_co":        90,
			"public.inc_heap_upd":  100,
		})

		// nothing changed on either side: every table is skipped, i.e. the
		// signatures recorded after a copy are stable
		before = relfilenodes()
		output = runIncremental()
		Expect(output).To(ContainSubstring("0 of 6 tables changed or never copied"))
		assertSkipped(before, tables...)
	})

	It("synchronizes sequences, detects DDL on heap tables and reports dropped source tables", func() {
		srcTestConn := testutils.SetupTestDbConn("source_db")
		destTestConn := testutils.SetupTestDbConn("target_db")
		tables := []string{"inc_seq", "inc_ddl", "inc_dropped"}
		stateDir, err := os.MkdirTemp("", "cbcopy_incremental")
		Expect(err).ToNot(HaveOccurred())
		defer func() {
			for _, t := range tables {
				testhelper.AssertQueryRuns(srcTestConn, "DROP TABLE IF EXISTS public."+t)
				testhelper.AssertQueryRuns(destTestConn, "DROP TABLE IF EXISTS public."+t)
			}
			srcTestConn.Close()
			destTestConn.Close()
			os.RemoveAll(stateDir)
		}()

		testhelper.AssertQueryRuns(srcTestConn, "CREATE TABLE public.inc_seq (id serial, i int)")
		testhelper.AssertQueryRuns(destTestConn, "CREATE TABLE public.inc_seq (id serial, i int)")
		testhelper.AssertQueryRuns(srcTestConn, "INSERT INTO public.inc_seq (i) SELECT generate_series(1,100)")
		// set the hint bits now, so that reading the table during the copy
		// doesn't dirty its pages and the next run can skip it
		testhelper.AssertQueryRuns(srcTestConn, "VACUUM public.inc_seq")
		testhelper.AssertQueryRuns(srcTestConn, "CREATE TABLE public.inc_ddl (i int)")
		testhelper.AssertQueryRuns(destTestConn, "CREATE TABLE public.inc_ddl (i int)")
		testhelper.AssertQueryRuns(srcTestConn, "INSERT INTO public.inc_ddl SELECT generate_series(1,100)")
		testhelper.AssertQueryRuns(srcTestConn, "CREATE TABLE public.inc_dropped (i int)")
		testhelper.AssertQueryRuns(destTestConn, "CREATE TABLE public.inc_dropped (i int)")
		testhelper.AssertQueryRuns(srcTestConn, "INSERT INTO public.inc_dropped SELECT generate_series(1,100)")

		runIncremental := func(tables ...string) string {
			includes := make([]string, 0, len(tables))
			for _, t := range tables {
				includes = append(includes, "source_db.public."+t)
			}
			return string(cbcopy(cbcopyPath,
				"--source-host", sourceConn.Host,
				"--source-port", strconv.Itoa(sourceConn.Port),
				"--source-user", sourceConn.User,
				"--dest-host", destConn.Host,
				"--dest-port", strconv.Itoa(destConn.Port),
				"--dest-user", destConn.User,
				"--include-table", strings.Join(includes, ","),
				"--dest-dbname", "target_db",
				"--incremental",
				"--incremental-strict",
				"--incremental-state-dir", stateDir))
		}

		// last_value isn't necessarily the number of rows (sequence caching),
		// so compare with the source sequence
		seqQuery := "SELECT last_value::text || ',' || is_called::text AS string FROM public.inc_seq_id_seq"
		output := runIncremental(tables...)
		Expect(output).To(ContainSubstring("3 of 3 tables changed or never copied"))
		Expect(output).To(ContainSubstring("Synchronized the values of 1 of 1 sequences"))
		firstValue := dbconn.MustSelectString(srcTestConn, seqQuery)
		Expect(dbconn.MustSelectString(destTestConn, seqQuery)).To(Equal(firstValue))

		seqRel := destRelfilenode(destTestConn, "public.inc_seq")
		ddlRel := destRelfilenode(destTestConn, "public.inc_ddl")

		// a new sequence value without a data change of the table
		testhelper.AssertQueryRuns(srcTestConn, "SELECT nextval('public.inc_seq_id_seq')")
		// doesn't rewrite the data files, but changes the content of the table;
		// the same DDL on the destination (the user keeps the definitions in
		// sync) changes neither its relfilenode nor its size, so the copy
		// must be triggered by the DDL time in the source signature
		testhelper.AssertQueryRuns(srcTestConn, "ALTER TABLE public.inc_ddl ADD COLUMN j int DEFAULT 7")
		testhelper.AssertQueryRuns(destTestConn, "ALTER TABLE public.inc_ddl ADD COLUMN j int DEFAULT 7")
		testhelper.AssertQueryRuns(srcTestConn, "DROP TABLE public.inc_dropped")

		output = runIncremental("inc_seq", "inc_ddl")
		Expect(output).To(ContainSubstring("1 source tables copied by a previous run no longer exist"))
		Expect(output).To(ContainSubstring("public.inc_dropped => public.inc_dropped"))
		Expect(destRelfilenode(destTestConn, "public.inc_seq")).To(Equal(seqRel), "inc_seq must be skipped")
		// copied again because of the DDL
		Expect(destRelfilenode(destTestConn, "public.inc_ddl")).ToNot(Equal(ddlRel), "inc_ddl must be copied")
		assertDataRestored(destTestConn, map[string]int{
			"public.inc_seq":     100,
			"public.inc_ddl":     100,
			"public.inc_dropped": 100,
		})
		Expect(dbconn.MustSelectString(destTestConn, "SELECT count(*) AS string FROM public.inc_ddl WHERE j = 7")).To(Equal("100"))
		secondValue := dbconn.MustSelectString(srcTestConn, seqQuery)
		Expect(secondValue).ToNot(Equal(firstValue))
		Expect(dbconn.MustSelectString(destTestConn, seqQuery)).To(Equal(secondValue))
	})

	It("synchronizes the sequences of schemas without copied tables", func() {
		srcTestConn := testutils.SetupTestDbConn("source_db")
		destTestConn := testutils.SetupTestDbConn("target_db")
		stateDir, err := os.MkdirTemp("", "cbcopy_incremental")
		Expect(err).ToNot(HaveOccurred())
		defer func() {
			for _, s := range []string{"inc_tbl", "inc_cnt"} {
				testhelper.AssertQueryRuns(srcTestConn, "DROP SCHEMA IF EXISTS "+s+" CASCADE")
			}
			for _, s := range []string{"inc_tbl", "inc_cnt", "inc_tbl_d", "inc_cnt_d"} {
				testhelper.AssertQueryRuns(destTestConn, "DROP SCHEMA IF EXISTS "+s+" CASCADE")
			}
			srcTestConn.Close()
			destTestConn.Close()
			os.RemoveAll(stateDir)
		}()

		// inc_cnt contains only a sequence, no table
		for _, c := range []*dbconn.DBConn{srcTestConn, destTestConn} {
			testhelper.AssertQueryRuns(c, "CREATE SCHEMA inc_tbl")
			testhelper.AssertQueryRuns(c, "CREATE TABLE inc_tbl.t (i int)")
			testhelper.AssertQueryRuns(c, "CREATE SCHEMA inc_cnt")
			testhelper.AssertQueryRuns(c, "CREATE SEQUENCE inc_cnt.ticket_seq")
		}
		// destination schemas of the --schema run
		testhelper.AssertQueryRuns(destTestConn, "CREATE SCHEMA inc_tbl_d")
		testhelper.AssertQueryRuns(destTestConn, "CREATE TABLE inc_tbl_d.t (i int)")
		testhelper.AssertQueryRuns(destTestConn, "CREATE SCHEMA inc_cnt_d")
		testhelper.AssertQueryRuns(destTestConn, "CREATE SEQUENCE inc_cnt_d.ticket_seq")
		testhelper.AssertQueryRuns(srcTestConn, "INSERT INTO inc_tbl.t SELECT generate_series(1,100)")

		runIncremental := func(args ...string) string {
			args = append([]string{
				"--source-host", sourceConn.Host,
				"--source-port", strconv.Itoa(sourceConn.Port),
				"--source-user", sourceConn.User,
				"--dest-host", destConn.Host,
				"--dest-port", strconv.Itoa(destConn.Port),
				"--dest-user", destConn.User,
				"--incremental",
				"--incremental-state-dir", stateDir}, args...)
			return string(cbcopy(cbcopyPath, args...))
		}
		seqQuery := func(schema string) string {
			return "SELECT last_value::text || ',' || is_called::text AS string FROM " + schema + ".ticket_seq"
		}
		advance := func(n int) string {
			testhelper.AssertQueryRuns(srcTestConn,
				"SELECT nextval('inc_cnt.ticket_seq') FROM generate_series(1,"+strconv.Itoa(n)+")")
			return dbconn.MustSelectString(srcTestConn, seqQuery("inc_cnt"))
		}

		// --dbname: all sequences of the database
		srcValue := advance(5)
		output := runIncremental("--dbname", "source_db", "--dest-dbname", "target_db")
		Expect(output).ToNot(ContainSubstring("don't exist on the destination database"))
		Expect(dbconn.MustSelectString(destTestConn, seqQuery("inc_cnt"))).To(Equal(srcValue))
		assertDataRestored(destTestConn, map[string]int{"inc_tbl.t": 100})

		// --schema with --dest-schema: the sequences of the selected schemas,
		// mapped to their destination schemas
		srcValue = advance(7)
		output = runIncremental(
			"--schema", "source_db.inc_tbl,source_db.inc_cnt",
			"--dest-schema", "target_db.inc_tbl_d,target_db.inc_cnt_d")
		Expect(output).ToNot(ContainSubstring("don't exist on the destination database"))
		Expect(dbconn.MustSelectString(destTestConn, seqQuery("inc_cnt_d"))).To(Equal(srcValue))
		assertDataRestored(destTestConn, map[string]int{"inc_tbl_d.t": 100})
	})
})

func destRelfilenode(conn *dbconn.DBConn, table string) string {
	return dbconn.MustSelectString(conn,
		"SELECT relfilenode::text AS string FROM pg_class WHERE oid = '"+table+"'::regclass")
}
