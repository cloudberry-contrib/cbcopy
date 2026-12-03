package copy

import (
	"fmt"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/apache/cloudberry-go-libs/gplog"
	"github.com/apache/cloudberry-go-libs/operating"
	"github.com/cloudberry-contrib/cbcopy/internal/dbconn"
	"github.com/cloudberry-contrib/cbcopy/meta/builtin"
	"github.com/cloudberry-contrib/cbcopy/option"
	"github.com/cloudberry-contrib/cbcopy/utils"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

/*
The main components of this file include:

1. Application Struct:
   - Represents the main application responsible for managing the entire copy
     process.
   - Holds connections to the source and destination databases, manages session
     settings, and coordinates the overall workflow.

2. Initialization and Setup:
   - The Application initializes logging, sets default flag values, and validates
     command-line flags.
   - Establishes database connections and prepares the environment for data
     transfer.

3. Copy Process:
   - The Application orchestrates the data copy process, including metadata
     migration and table data transfer.
   - Utilizes a CopyManager to handle concurrent copying of tables and a
     MetadataManager for managing metadata operations.

4. Cleanup and Teardown:
   - Ensures all resources, such as database connections, are properly closed
     after the copy process is complete.
   - Handles errors and performs necessary cleanup in case of failures or
     interruptions.

5. Command Execution:
   - The Run method serves as the entry point for executing the copy operation,
     coordinating the setup, execution, and teardown phases.

This file is essential for managing data transfer operations in distributed
database systems, providing a structured and efficient approach to copying data
between clusters.
*/

type SessionGUCs struct {
	ClientEncoding string `db:"client_encoding"`
}

type Application struct {
	srcManageConn        *dbconn.DBConn
	destManageConn       *dbconn.DBConn
	destSegmentsHostInfo []utils.SegmentHostInfo
	srcSegmentsHostInfo  []utils.SegmentHostInfo
	queryManager         *QueryManager
	queryWrapper         *QueryWrapper
	timestamp            string
	applicationName      string
	encodingGuc          SessionGUCs
}

func NewApplication() *Application {
	qm := NewQueryManager()
	return &Application{
		queryManager: qm,
		queryWrapper: NewQueryWrapper(qm),
	}
}

func (app *Application) Initialize(cmd *cobra.Command) {
	app.timestamp = utils.CurrentTimestamp()
	app.applicationName = "cbcopy_" + app.timestamp

	gplog.SetLogFileNameFunc(func(program, logdir string) string {
		return fmt.Sprintf("%v/%v.log", logdir, app.applicationName)
	})

	gplog.InitializeLogging("cbcopy", "")

	utils.CleanupGroup = &sync.WaitGroup{}
	utils.CleanupGroup.Add(1)

	app.SetFlagDefaults(cmd.Flags())
	utils.CmdFlags = cmd.Flags()

	utils.InitializeSignalHandler(app.doCleanup, "cbcopy process", &utils.WasTerminated)
}

// SetFlagDefaults sets the default values for the command-line flags.
func (app *Application) SetFlagDefaults(flagSet *pflag.FlagSet) {
	flagSet.Bool(option.APPEND, false, "Append destination table if it exists")
	flagSet.StringSlice(option.DBNAME, []string{}, "The database(s) to be copied, separated by commas")
	flagSet.Bool(option.DEBUG, false, "Print debug log messages")
	flagSet.StringSlice(option.DEST_DBNAME, []string{}, "The database(s) in destination cluster to copy to, separated by commas")
	flagSet.String(option.DEST_HOST, "127.0.0.1", "The host of destination cluster. Must be reachable from the source cluster under --connection-mode push.")
	flagSet.Int(option.DEST_PORT, 5432, "The port of destination cluster")
	flagSet.StringSlice(option.DEST_TABLE, []string{}, "The renamed dest table(s) for include-table, separated by commas")
	flagSet.String(option.DEST_TABLE_FILE, "", "The renamed dest table(s) for include-table-file, The line format is \"dbname.schema.table\"")
	flagSet.String(option.DEST_USER, "gpadmin", "The user of destination cluster")
	flagSet.StringSlice(option.EXCLUDE_TABLE, []string{}, "Copy all tables except the specified table(s), separated by commas")
	flagSet.String(option.EXCLUDE_TABLE_FILE, "", "Copy all tables except the specified table(s) listed in the file, The line format is \"dbname.schema.table\"")
	flagSet.Bool(option.FULL, false, "Copy full data cluster")
	flagSet.Bool("help", false, "Print help info and exit")
	flagSet.StringSlice(option.INCLUDE_TABLE, []string{}, "Copy only the specified table(s), separated by commas, in the format database.schema.table")
	flagSet.String(option.INCLUDE_TABLE_FILE, "", "Copy only the specified table(s) listed in the file, The line format is \"dbname.schema.table\"")
	flagSet.Int(option.COPY_JOBS, 4, "The maximum number of tables that concurrently copies, valid values are between 1 and 512")
	flagSet.Int(option.METADATA_JOBS, 2, "The maximum number of metadata restore tasks, valid values are between 1 and 512")
	flagSet.Bool(option.METADATA_ONLY, false, "Only copy metadata, do not copy data")
	flagSet.Bool(option.GLOBAL_METADATA_ONLY, false, "Only copy global metadata, do not copy data")
	flagSet.Bool(option.DATA_ONLY, false, "Only copy data, do not copy metadata")
	flagSet.Bool(option.WITH_GLOBAL_METADATA, false, "Copy global metadata objects (default: false)")
	flagSet.Bool(option.COMPRESSION, false, "Enable compression for data transfer (master: snappy, segment: zstd by default)")
	flagSet.String(option.COMPRESS_TYPE, "zstd", "Compression algorithm for segment copy: \"gzip\", \"snappy\", or \"zstd\" (master copy always uses snappy)")
	flagSet.Int(option.ON_SEGMENT_THRESHOLD, 1000000, "Copy between Coordinators directly, if the table has smaller or same number of rows")
	flagSet.Bool(option.QUIET, false, "Suppress non-warning, non-error log messages")
	flagSet.String(option.SOURCE_HOST, "127.0.0.1", "The host of source cluster. Must be reachable from the destination cluster under --connection-mode pull.")
	flagSet.Int(option.SOURCE_PORT, 5432, "The port of source cluster")
	flagSet.String(option.SOURCE_USER, "gpadmin", "The user of source cluster")
	flagSet.Bool(option.SKIP_EXISTING, false, "Skip copying a table if it already exists in the destination database")
	flagSet.Bool(option.TRUNCATE, false, "Truncate destination table if it exists prior to copying data")
	flagSet.StringSlice(option.SCHEMA, []string{}, "The schema(s) to be copied, separated by commas, in the format database.schema")
	flagSet.StringSlice(option.DEST_SCHEMA, []string{}, "The schema(s) in destination database to copy to, separated by commas")
	flagSet.Bool(option.VERBOSE, false, "Print verbose log messages")
	flagSet.Bool(option.VALIDATE, true, "Perform data validation when copy is complete")
	flagSet.String(option.SCHEMA_MAPPING_FILE, "", "Schema mapping file, The line format is \"source_dbname.source_schema,dest_dbname.dest_schema\"")
	flagSet.String(option.OWNER_MAPPING_FILE, "", "Object owner mapping file, The line format is \"source_role_name,dest_role_name\"")
	flagSet.String(option.DEST_TABLESPACE, "", "Create all database objects in the specified tablespace on destination database")
	flagSet.String(option.TABLESPACE_MAPPING_FILE, "", "Tablespace mapping file, The line format is \"source_tablespace_name,dest_tablespace_name\"")
	flagSet.Bool("version", false, "Print version number and exit")
	flagSet.String(option.DATA_PORT_RANGE, "1024-65535", "The range of listening port number to choose for receiving data on dest cluster")
	flagSet.String(option.CONNECTION_MODE, "push", "Connection mode, 'push' (source connects to dest) or 'pull' (dest connects to source)")
	flagSet.Bool(option.INCREMENTAL, false, "Only copy tables whose data changed since the last incremental copy (implies --data-only and --truncate)")
	flagSet.String(option.INCREMENTAL_STATE_DIR, "", "Directory of the state files used by --incremental (default: $HOME/gpAdminLogs)")
	flagSet.Bool(option.INCREMENTAL_STRICT, false, "With --incremental, fail if the change signature of a table can't be captured because of an error, instead of copying the table")
}

// doFlagValidation validates the command-line flags and performs necessary checks.
func (app *Application) doFlagValidation(cmd *cobra.Command) {
	vm := NewValidatorManager(cmd.Flags())
	err := vm.ValidateAll()
	gplog.FatalOnError(err)
}

func (app *Application) setLoggerVerbosity() {
	if utils.MustGetFlagBool(option.QUIET) {
		gplog.SetVerbosity(gplog.LOGERROR)
	} else if utils.MustGetFlagBool(option.DEBUG) {
		gplog.SetVerbosity(gplog.LOGDEBUG)
	} else if utils.MustGetFlagBool(option.VERBOSE) {
		gplog.SetVerbosity(gplog.LOGVERBOSE)
	}
}

func (app *Application) initializeConnectionPool(dbname, username, host string, port, numConns int) *dbconn.DBConn {
	dbConn := dbconn.NewDBConn(dbname, username, host, port)
	dbConn.MustConnect(numConns)
	utils.ValidateGPDBVersionCompatibility(dbConn)

	qm := NewQueryManager()
	for connNum := 0; connNum < dbConn.NumConns; connNum++ {
		dbConn.MustExec(qm.GetSessionSetupQuery(dbConn, app.applicationName), connNum)
	}

	return dbConn
}

// doSetup initializes the application, sets the logger verbosity, and prepares
// for the copy operation based on the specified flags.
func (app *Application) doSetup() {
	app.setLoggerVerbosity()

	if utils.MustGetFlagBool(option.GLOBAL_METADATA_ONLY) {
		option.MakeIncludeOptions(utils.CmdFlags, CbcopyTestTable)
	}

	gplog.Debug("Starting cbcopy with arguments: [%s]", strings.Join(os.Args, " "))
	gplog.Info("Starting copy (timestamp=%s)...", app.timestamp)

	if utils.MustGetFlagBool(option.INCREMENTAL) {
		// Like cbtransfer's increment mode, the incremental copy only
		// synchronizes table data; the table definitions must already exist
		// on the destination (e.g. created by a previous --metadata-only run).
		if !utils.MustGetFlagBool(option.DATA_ONLY) {
			gplog.Info("Option --incremental is specified, only table data will be copied (implies --data-only)")
			err := utils.CmdFlags.Set(option.DATA_ONLY, "true")
			gplog.FatalOnError(err)
		}
		if !utils.MustGetFlagBool(option.TRUNCATE) {
			err := utils.CmdFlags.Set(option.TRUNCATE, "true")
			gplog.FatalOnError(err)
		}
	}

	var err error
	config, err = option.NewOption(utils.CmdFlags)
	gplog.FatalOnError(err)
	builtin.SetOption(config)

	gplog.Info("Establishing 1 source db management connection(s)...")
	app.srcManageConn = app.initializeConnectionPool("postgres",
		utils.MustGetFlagString(option.SOURCE_USER),
		utils.MustGetFlagString(option.SOURCE_HOST),
		utils.MustGetFlagInt(option.SOURCE_PORT),
		utils.MustGetFlagInt(option.COPY_JOBS))

	if utils.MustGetFlagBool(option.GLOBAL_METADATA_ONLY) {
		err = app.queryManager.CreateTestTable(app.srcManageConn, CbcopyTestTable)
		gplog.FatalOnError(err)
	}

	gplog.Info("Establishing %v dest db management connection(s)...",
		utils.MustGetFlagInt(option.COPY_JOBS))
	app.destManageConn = app.initializeConnectionPool("postgres",
		utils.MustGetFlagString(option.DEST_USER),
		utils.MustGetFlagString(option.DEST_HOST),
		utils.MustGetFlagInt(option.DEST_PORT),
		utils.MustGetFlagInt(option.COPY_JOBS))
}

func (app *Application) initializeConn(srcDbName, destDbName string) (*dbconn.DBConn, *dbconn.DBConn, *dbconn.DBConn, *dbconn.DBConn) {
	var srcMetaConn, destMetaConn, srcConn, destConn *dbconn.DBConn

	gplog.Info("Establishing 1 source db (%v) metadata connection(s)...", srcDbName)
	srcMetaConn = app.initializeConnectionPool(srcDbName,
		utils.MustGetFlagString(option.SOURCE_USER),
		utils.MustGetFlagString(option.SOURCE_HOST),
		utils.MustGetFlagInt(option.SOURCE_PORT),
		1)

	if config.ContainsMetadata(utils.MustGetFlagBool(option.METADATA_ONLY), utils.MustGetFlagBool(option.DATA_ONLY)) {
		app.queryManager.CreateDatabaseIfNotExists(app.destManageConn, destDbName)
	}

	gplog.Info("Establishing %v dest db (%v) metadata connection(s)...", utils.MustGetFlagInt(option.METADATA_JOBS), destDbName)
	destMetaConn = app.initializeConnectionPool(destDbName,
		utils.MustGetFlagString(option.DEST_USER),
		utils.MustGetFlagString(option.DEST_HOST),
		utils.MustGetFlagInt(option.DEST_PORT),
		utils.MustGetFlagInt(option.METADATA_JOBS))

	gplog.Info("Establishing %v dest db (%v) data connection(s)...", utils.MustGetFlagInt(option.COPY_JOBS), destDbName)
	destConn = app.initializeConnectionPool(destDbName,
		utils.MustGetFlagString(option.DEST_USER),
		utils.MustGetFlagString(option.DEST_HOST),
		utils.MustGetFlagInt(option.DEST_PORT),
		utils.MustGetFlagInt(option.COPY_JOBS))

	numJobs := utils.MustGetFlagInt(option.COPY_JOBS)
	gplog.Info("Establishing %v source db (%v) data connection(s)...", numJobs, srcDbName)
	srcConn = app.initializeConnectionPool(srcDbName,
		utils.MustGetFlagString(option.SOURCE_USER),
		utils.MustGetFlagString(option.SOURCE_HOST),
		utils.MustGetFlagInt(option.SOURCE_PORT),
		numJobs)

	app.encodingGuc = SessionGUCs{}
	err := srcConn.Get(&app.encodingGuc, "SHOW client_encoding;")
	gplog.FatalOnError(err)

	return srcMetaConn, destMetaConn, srcConn, destConn
}

func (app *Application) initializeClusterResources() {
	if config.GetConnectionMode() == option.ConnectionModePush {
		app.srcSegmentsHostInfo = utils.GetSegmentsHost(app.srcManageConn)
		app.destSegmentsHostInfo = utils.GetSegmentsIpAddress(app.destManageConn, app.timestamp)
	} else {
		app.srcSegmentsHostInfo = utils.GetSegmentsIpAddress(app.srcManageConn, app.timestamp)
		app.destSegmentsHostInfo = utils.GetSegmentsHost(app.destManageConn)
	}

	if len(app.srcSegmentsHostInfo) == 0 {
		gplog.FatalOnError(fmt.Errorf("no source segments found"))
	}
	if len(app.destSegmentsHostInfo) == 0 {
		gplog.FatalOnError(fmt.Errorf("no destination segments found"))
	}

	var listenConn *dbconn.DBConn
	if config.GetConnectionMode() == option.ConnectionModePush {
		listenConn = app.destManageConn
	} else {
		listenConn = app.srcManageConn
	}

	ph := NewPortHelper(listenConn)
	err := ph.CreateHelperPortTable(app.timestamp)
	gplog.FatalOnError(err)
}

func (app *Application) needGlobalMetaData(isFirstDB bool) bool {
	if utils.MustGetFlagBool(option.WITH_GLOBAL_METADATA) {
		return true
	}

	if config.GetCopyMode() == option.CopyModeFull && isFirstDB {
		return true
	}

	return false
}

// doCopy orchestrates the entire data copy process for each database pair.
// It initializes cluster resources, manages metadata migration, and handles
// the copying of table data. The function tracks the total elapsed time for
// the copy operation and ensures proper cleanup and resource management.
func (app *Application) doCopy() {
	start := time.Now()

	app.initializeClusterResources()

	i := 0
	dbMap := app.queryWrapper.GetDbNameMap(app.srcManageConn)
	for srcDbName, destDbName := range dbMap {
		srcMetaConn, destMetaConn, srcConn, destConn := app.initializeConn(srcDbName, destDbName)
		srcTables, destTables, nonPhysicalRels, partNameMap := app.queryWrapper.GetUserTables(srcConn, destConn)

		if len(srcTables) == 0 && len(nonPhysicalRels) == 0 {
			continue
		}

		// --skip-existing: drop already-on-destination pairs from the parallel
		// src/dest arrays before TableMap is built. TableMap is consumed by
		// RestoreCleanup at the tail of restorePredata, which re-sends every
		// remaining tabMap entry into the data channel as a "DDL was a no-op,
		// still need data copy" fallback. Filtering only inside MigrateMetadata
		// (where this used to live) is too late: TableMap is already frozen,
		// so RestoreCleanup picks up the to-be-skipped tables anyway and the
		// flag is effectively a no-op for any --full / --dbname / --schema
		// copy. partNameMap (dest root FQN -> dest leaf FQNs) lets the filter
		// recognise leaves whose root is already on dest, matching the DDL
		// filter's walkToRoot semantics; without it, missing leaves are kept
		// here, escape the DDL filter (which would have skipped them via
		// root-exists), and crash the data copy with "relation does not
		// exist". See issue #34.
		if utils.MustGetFlagBool(option.SKIP_EXISTING) {
			srcTables, destTables = filterTablePairsByDestExisting(srcDbName, destDbName, srcTables, destTables, partNameMap)
		}

		var incrState *IncrementalState
		var incrTracker *IncrementalTracker
		if utils.MustGetFlagBool(option.INCREMENTAL) {
			incrState, incrTracker = app.prepareIncremental(srcDbName, destDbName, srcConn, destConn, &srcTables, &destTables)
		}

		metaManager := NewMetadataManager(srcMetaConn, destMetaConn, app.queryManager, app.queryWrapper,
			app.needGlobalMetaData(i == 0), utils.MustGetFlagBool(option.METADATA_ONLY),
			app.timestamp, partNameMap, app.queryWrapper.FormUserTableMap(srcTables, destTables),
			config.GetOwnerMap(), config.GetTablespaceMap())
		metaManager.Open()

		tablec, pgsd := metaManager.MigrateMetadata(srcTables, destTables, nonPhysicalRels)
		if !utils.MustGetFlagBool(option.METADATA_ONLY) {
			copyManager := NewCopyManager(srcConn, destConn, app.destManageConn, app.srcManageConn,
				app.srcSegmentsHostInfo, app.destSegmentsHostInfo, app.timestamp,
				app.applicationName, &app.encodingGuc, pgsd)
			copyManager.incremental = incrTracker
			copyManager.Copy(tablec)
			if incrTracker != nil {
				// the copy workers are done, the connections can be reused
				incrTracker.SyncSequences(srcConn, destConn)
			}
			copyManager.Close()
		}

		metaManager.Wait()

		if pgsd != nil {
			pgsd.Finish()
		}

		metaManager.RestorePostMetadata(srcDbName, app.timestamp)
		metaManager.Close()
		if incrState != nil {
			if err := incrState.Close(); err != nil {
				gplog.Warn("[incremental] Failed to compact incremental state file %v: %v", incrState.path, err)
			}
		}
		app.queryWrapper.ResetCache()

		i++
	}

	// --skip-existing: emit a single summary line and persist the list of
	// bypassed tables once all databases have been processed. No-ops when
	// the option wasn't used or nothing was skipped.
	builtin.LogSkipExistingSummary()
	if err := builtin.WriteSkipExistingList(app.timestamp); err != nil {
		gplog.Warn("[skip-existing] failed to write skip_existing.list: %v", err)
	}

	gplog.Info("Total elapsed time: %v", time.Since(start))
}

// prepareIncremental opens the incremental state of a database pair, captures
// the change signatures and removes the unchanged table pairs from srcTables
// and destTables.
func (app *Application) prepareIncremental(srcDbName, destDbName string, srcConn, destConn *dbconn.DBConn,
	srcTables, destTables *[]option.Table) (*IncrementalState, *IncrementalTracker) {
	gplog.FatalOnError(CheckDuplicateDestTables(*srcTables, *destTables))

	statePath := IncrementalStateFilePath(utils.MustGetFlagString(option.INCREMENTAL_STATE_DIR),
		utils.MustGetFlagString(option.SOURCE_HOST), utils.MustGetFlagInt(option.SOURCE_PORT), srcDbName,
		utils.MustGetFlagString(option.DEST_HOST), utils.MustGetFlagInt(option.DEST_PORT), destDbName)

	state, err := OpenIncrementalState(statePath)
	gplog.FatalOnError(err)
	gplog.Info("[incremental] Using state file %v (%v table records)", statePath, state.Len())

	tracker, err := NewIncrementalTracker(state, srcConn, destConn, *srcTables, *destTables,
		utils.MustGetFlagBool(option.INCREMENTAL_STRICT))
	if err != nil {
		state.Close()
		gplog.Fatal(err, "")
	}

	if missing := tracker.MissingDestTables(*srcTables, *destTables); len(missing) > 0 {
		gplog.Warn("[incremental] %v destination tables don't exist, their copy will fail; "+
			"create them first (e.g. with --metadata-only for these tables): %v", len(missing), abbreviateList(missing, 20))
	}
	if orphans := tracker.CheckOrphans(); len(orphans) > 0 {
		gplog.Warn("[incremental] %v source tables copied by a previous run no longer exist, "+
			"their destination tables still contain the data of the last copy: %v", len(orphans), abbreviateList(orphans, 20))
	}

	// The sequences belong to all copied tables, not only to the changed ones.
	leafToRoot := make(map[string]string)
	leaves, err := app.queryWrapper.GetPartitionLeafTables(srcConn, false)
	if err != nil {
		gplog.Warn("[incremental] Failed to get the partition tables of the source database: %v, "+
			"sequences of partitioned tables may not be synchronized", err)
	}
	for _, l := range leaves {
		leafToRoot[l.LeafName] = l.RootName
	}
	tracker.sequences, err = collectSequencePairs(srcConn, *srcTables, *destTables, leafToRoot,
		config.GetCopyMode() == option.CopyModeTable)
	if err != nil {
		gplog.Error("[incremental] Failed to get the sequences of the source database: %v, sequence values are not synchronized", err)
	}

	total := len(*srcTables)
	*srcTables, *destTables = tracker.Filter(*srcTables, *destTables)
	unchanged := tracker.Unchanged()
	if changed := tracker.DestChanged(); len(changed) > 0 {
		gplog.Warn("[incremental] %v destination tables were changed since the last copy (their source tables were not), "+
			"they are copied again; the destination tables should not be written between incremental runs: %v",
			len(changed), abbreviateList(changed, 20))
	}

	gplog.Info("[incremental] Database \"%v\" => \"%v\": %v of %v tables changed or never copied, %v tables unchanged and skipped",
		srcDbName, destDbName, len(*srcTables), total, len(unchanged))

	if len(unchanged) > 0 {
		currentUser, _ := operating.System.CurrentUser()
		f := utils.OpenDataFile(fmt.Sprintf("%s/gpAdminLogs/%v_%v", currentUser.HomeDir, UnchangedFileName, app.timestamp))
		for _, pair := range unchanged {
			utils.WriteDataFile(f, srcDbName+"."+pair+"\n")
		}
		utils.CloseDataFile(f)
	}

	return state, tracker
}

func (app *Application) doTeardown() {
	failed := false
	defer func() {
		app.doCleanup(failed)

		errorCode := gplog.GetErrorCode()
		if errorCode == 0 {
			gplog.Info("Copy completed successfully")
		}
		os.Exit(errorCode)
	}()

	errStr := ""
	if err := recover(); err != nil {
		// gplog's Fatal will cause a panic with error code 2
		if gplog.GetErrorCode() != 2 {
			gplog.Error("%v: %s", err, debug.Stack())
			gplog.SetErrorCode(2)
		} else {
			errStr = fmt.Sprintf("%v", err)
		}
		failed = true
	}

	if utils.WasTerminated {
		/*
		 * Don't print an error if the copy was canceled, as the signal handler will
		 * take care of cleanup and return codes. Just wait until the signal handler
		 * 's DoCleanup completes so the main goroutine doesn't exit while cleanup
		 * is still in progress.
		 */
		utils.CleanupGroup.Wait()
		failed = true
		return
	}

	if errStr != "" {
		fmt.Println(errStr)
	}
}

// doCleanup handles the cleanup process, including closing connections,
// terminating hanging copy sessions, and ensuring proper resource management.
func (app *Application) doCleanup(failed bool) {
	defer func() {
		if err := recover(); err != nil {
			gplog.Warn("Encountered error during cleanup: %v", err)
		}
		gplog.Verbose("Cleanup complete")
		utils.CleanupGroup.Done()
	}()

	gplog.Verbose("Beginning cleanup")

	if utils.WasTerminated {
		// It is possible for the COPY command to become orphaned if an agent process is killed
		utils.TerminateHangingCopySessions(app.srcManageConn, app.applicationName)
		if app.destManageConn != nil {
			utils.TerminateHangingCopySessions(app.destManageConn, app.applicationName)
		}
	}

	if app.srcManageConn != nil {
		app.srcManageConn.Close()
	}

	if app.destManageConn != nil {
		app.destManageConn.Close()
	}
}

// Run is the main entry point for the cbcopy application.
func (app *Application) Run(cmd *cobra.Command) {
	defer app.doTeardown()

	app.doFlagValidation(cmd)
	app.doSetup()
	app.doCopy()
}
