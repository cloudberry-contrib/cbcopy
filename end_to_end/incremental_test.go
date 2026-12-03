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

		// An extra row on the destination doesn't change its relfilenode, so
		// it stays there as long as the source table is skipped. This makes
		// the skipped tables observable.
		testhelper.AssertQueryRuns(destTestConn, "INSERT INTO public.inc_heap_same VALUES (0)")
		testhelper.AssertQueryRuns(destTestConn, "INSERT INTO public.inc_ao VALUES (0)")

		testhelper.AssertQueryRuns(srcTestConn, "UPDATE public.inc_heap_upd SET i = -i WHERE i <= 10")
		testhelper.AssertQueryRuns(srcTestConn, "DELETE FROM public.inc_heap_empty")
		testhelper.AssertQueryRuns(srcTestConn, "DELETE FROM public.inc_co WHERE i <= 10")
		// same modcount as before the truncate, detected by relfilenode/DDL time
		testhelper.AssertQueryRuns(srcTestConn, "TRUNCATE public.inc_ao_trunc")
		testhelper.AssertQueryRuns(srcTestConn, "INSERT INTO public.inc_ao_trunc SELECT generate_series(1,50)")

		output = runIncremental()
		// inc_heap_upd may be counted twice in later runs because of hint
		// bits, so only assert the unchanged tables here.
		Expect(output).To(ContainSubstring("tables changed or never copied"))
		assertDataRestored(destTestConn, map[string]int{
			"public.inc_heap_same":  101, // skipped
			"public.inc_ao":         101, // skipped
			"public.inc_heap_upd":   100,
			"public.inc_heap_empty": 0,
			"public.inc_co":         90,
			"public.inc_ao_trunc":   50,
		})
		Expect(dbconn.MustSelectString(destTestConn, "SELECT count(*) AS string FROM public.inc_heap_upd WHERE i < 0")).To(Equal("10"))

		// a truncated destination table is copied again
		testhelper.AssertQueryRuns(destTestConn, "TRUNCATE public.inc_heap_same")
		runIncremental()
		assertDataRestored(destTestConn, map[string]int{
			"public.inc_heap_same": 100,
			"public.inc_ao":        101, // still skipped
		})
	})
})
