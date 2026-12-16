using Dapper;
using FMSoftlab.DataAccess;
using Microsoft.Data.SqlClient;
using Microsoft.Data.SqlClient.Server;
using Microsoft.Extensions.Logging;
using Serilog;
using Serilog.Extensions.Logging;
using System;
using System.Data;
using System.Globalization;
using ExecutionContext = FMSoftlab.DataAccess.ExecutionContext;
namespace FMSoftlab.DataAccess.Tests
{
    public class DataAccessUnitTests
    {
        private readonly ILogger<DataAccessUnitTests> _logger;
        private readonly int CheckValue = 123456;
        private readonly string _connectionString = TestConfig.ConnectionString;

        public DataAccessUnitTests()
        {
            var logger = new LoggerConfiguration()
          .MinimumLevel.Verbose()
          .WriteTo.Console()
          .WriteTo.File(TestConfig.LogFilePath, rollingInterval: RollingInterval.Day, shared: true)
          .CreateLogger();

            var loggerFactory = new SerilogLoggerFactory(logger);
            _logger = loggerFactory.CreateLogger<DataAccessUnitTests>();
        }

        [Fact]
        public async Task Select_ExecuteScalar_1()
        {
            int id = 0;
            ExecutionContext context = new ExecutionContext(_connectionString);
            using (ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger))
            {
                using (SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger))
                {
                    tm.BeginTransaction();
                    DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });
                    SqlExecution execution = new SqlExecution(context, tm, "Select @Id as Id", dyn, CommandType.Text, _logger);
                    id = await execution.ExecuteScalar<int>();
                    tm.Rollback();
                }
            }
            Assert.Equal(CheckValue, id);
        }

        [Fact]
        public async Task Select_ExecuteScalar_2()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });
            SqlExecution execution = new SqlExecution(context, "Select @Id as Id", dyn, CommandType.Text, _logger);
            int id = await execution.ExecuteScalar<int>();
            Assert.Equal(CheckValue, id);
        }

        [Fact]
        public async Task Select_Query_1()
        {
            int id = 0;
            ExecutionContext context = new ExecutionContext(_connectionString);
            using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
            using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);

            DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });
            tm.BeginTransaction();
            SqlExecution execution = new SqlExecution(context, tm, "Select @Id as Id", dyn, CommandType.Text, _logger);
            id = (await execution.Query<int>()).FirstOrDefault();
            tm.Rollback();


            Assert.Equal(CheckValue, id);
        }

        [Fact]
        public async Task Select_Query_2()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });
            SqlExecution execution = new SqlExecution(context, "Select @Id as Id", dyn, CommandType.Text, _logger);
            int id = (await execution.Query<int>()).FirstOrDefault();
            Assert.Equal(CheckValue, id);
        }

        [Fact]
        public async Task Select_FirstOrDefault_1()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });
            SqlExecution execution = new SqlExecution(context, "Select @Id as Id", dyn, CommandType.Text, _logger);
            int id = await execution.FirstOrDefault<int>();
            Assert.Equal(CheckValue, id);
        }

        [Fact]
        public async Task Select_FirstOrDefault_2()
        {
            int id = 0;
            ExecutionContext context = new ExecutionContext(_connectionString);
            using (ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger))
            {
                using (SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger))
                {
                    tm.BeginTransaction();
                    DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });
                    SqlExecution execution = new SqlExecution(context, tm, "Select @Id as Id", dyn, CommandType.Text, _logger);
                    id = await execution.FirstOrDefault<int>();
                    tm.Rollback();
                }
            }
            Assert.Equal(CheckValue, id);
        }

        [Fact]
        public async Task Select_QueryMultiple_1()
        {
            int int1 = 0;
            int int2 = 0;
            int int3 = 0;
            ExecutionContext context = new ExecutionContext(_connectionString);
            await using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
            await using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);
            DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });
            tm.BeginTransaction();
            SqlExecution execution = new SqlExecution(context, tm, "Select @Id as Id;Select @Id as Id;Select @Id as Id", dyn, CommandType.Text, _logger);
            await execution.QueryMultiple(async (x) =>
            {
                int1 = (await x.ReadAsync<int>()).FirstOrDefault();
                int2 = (await x.ReadAsync<int>()).FirstOrDefault();
                int3 = (await x.ReadAsync<int>()).FirstOrDefault();
            });
            tm.Rollback();
            Assert.Equal(CheckValue, int1);
            Assert.Equal(CheckValue, int2);
            Assert.Equal(CheckValue, int3);
        }

        [Fact]
        public async Task Select_QueryMultiple_2()
        {
            int int1 = 0;
            int int2 = 0;
            int int3 = 0;
            ExecutionContext context = new ExecutionContext(_connectionString);
            DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });
            SqlExecution execution = new SqlExecution(context, "Select @Id as Id;Select @Id as Id;Select @Id as Id", dyn, CommandType.Text, _logger);
            await execution.QueryMultiple(async (x) =>
            {
                int1 = (await x.ReadAsync<int>()).FirstOrDefault();
                int2 = (await x.ReadAsync<int>()).FirstOrDefault();
                int3 = (await x.ReadAsync<int>()).FirstOrDefault();
            });
            Assert.Equal(CheckValue, int1);
            Assert.Equal(CheckValue, int2);
            Assert.Equal(CheckValue, int3);
        }

        [Fact]
        public async Task Execute_2()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            await using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
            await using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);
            DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });
            tm.BeginTransaction();
            SqlExecution execution = new SqlExecution(context, tm, "Select @Id as Id;", dyn, CommandType.Text, _logger);
            await execution.Execute();
            tm.Rollback();
        }


        [Fact]
        public async Task Execute_1()
        {
            int id1 = 0;
            int id2 = 0;
            ExecutionContext context = new ExecutionContext(_connectionString);
            DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });
            await using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
            await using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);
            await tm.BeginTransactionAsync();
            await new SqlExecution(context, tm, "create table #temptable(Id int);insert into #temptable(Id) values(10);", null!, CommandType.Text, _logger).Execute();
            id1 = await new SqlExecution(context, tm, "select id from #temptable", null!, CommandType.Text, _logger).FirstOrDefault<int>();
            await new SqlExecution(context, tm, "update t set t.id=@Id from #temptable t;", dyn, CommandType.Text, _logger).Execute();
            id2 = await new SqlExecution(context, tm, "select t.id from #temptable t where id=@Id", dyn, CommandType.Text, _logger).FirstOrDefault<int>();
            await tm.RollbackAsync();
            Assert.Equal(10, id1);
            Assert.Equal(CheckValue, id2);
        }

        [Fact]
        public async Task Execute_ConnectionPool()
        {
            Task[] tasks = Enumerable.Range(0, 50)
                .Select(_ => Execute_1())
                .ToArray();

            await Task.WhenAll(tasks);
        }

        private sealed class StreamRow
        {
            public int Id { get; set; }
            public int TranCount { get; set; }
        }

        [Fact]
        public async Task QueryUnbufferedAsync_OwnedTransaction()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            SqlExecution execution = new SqlExecution(
                context,
                "SELECT v.Id, @@TRANCOUNT AS TranCount FROM (VALUES (1), (2), (3)) AS v(Id)",
                null,
                CommandType.Text,
                _logger);

            List<StreamRow> rows = new List<StreamRow>();
            await foreach (StreamRow row in execution.QueryUnbufferedAsync<StreamRow>())
            {
                rows.Add(row);
            }

            Assert.Equal(new[] { 1, 2, 3 }, rows.Select(r => r.Id));
            Assert.All(rows, r => Assert.Equal(1, r.TranCount));
        }

        [Fact]
        public async Task QueryUnbufferedAsync_OwnedNoTransaction()
        {
            ExecutionContext context = new ExecutionContext(_connectionString) { BeginTransaction = false };
            SqlExecution execution = new SqlExecution(
                context,
                "SELECT v.Id, @@TRANCOUNT AS TranCount FROM (VALUES (1), (2), (3)) AS v(Id)",
                null,
                CommandType.Text,
                _logger);

            List<StreamRow> rows = new List<StreamRow>();
            await foreach (StreamRow row in execution.QueryUnbufferedAsync<StreamRow>())
            {
                rows.Add(row);
            }

            Assert.Equal(new[] { 1, 2, 3 }, rows.Select(r => r.Id));
            Assert.All(rows, r => Assert.Equal(0, r.TranCount));
        }

        [Fact]
        public async Task QueryUnbufferedAsync_ExternalTransaction()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
            using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);
            tm.BeginTransaction();

            await new SqlExecution(
                context,
                tm,
                "CREATE TABLE #temptable(Id int); INSERT INTO #temptable(Id) VALUES (10), (20), (30);",
                null,
                CommandType.Text,
                _logger).Execute();

            List<int> ids = new List<int>();
            await foreach (int id in new SqlExecution(context, tm, "SELECT Id FROM #temptable ORDER BY Id", null, CommandType.Text, _logger).QueryUnbufferedAsync<int>())
            {
                ids.Add(id);
            }

            int count = await new SqlExecution(context, tm, "SELECT COUNT(*) FROM #temptable", null, CommandType.Text, _logger).ExecuteScalar<int>();
            tm.Rollback();

            Assert.Equal(new[] { 10, 20, 30 }, ids);
            Assert.Equal(3, count);
        }

        [Fact]
        public async Task QueryUnbufferedAsync_Dynamic()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });
            SqlExecution execution = new SqlExecution(context, "SELECT @Id AS Id", dyn, CommandType.Text, _logger);

            List<int> ids = new List<int>();
            await foreach (dynamic row in execution.QueryUnbufferedAsync())
            {
                ids.Add((int)row.Id);
            }

            Assert.Equal(new[] { CheckValue }, ids);
        }

        [Fact]
        public async Task QueryUnbufferedAsync_EarlyBreak()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            SqlExecution execution = new SqlExecution(
                context,
                "SELECT v.Id FROM (VALUES (1), (2), (3), (4), (5)) AS v(Id)",
                null,
                CommandType.Text,
                _logger);

            List<int> rows = new List<int>();
            await foreach (int id in execution.QueryUnbufferedAsync<int>())
            {
                rows.Add(id);
                break;
            }

            Assert.Equal(new[] { 1 }, rows);
        }

        [Fact]
        public async Task QueryUnbufferedAsync_Cancellation()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            SqlExecution execution = new SqlExecution(
                context,
                "SELECT v.Id FROM (VALUES (1), (2), (3), (4), (5)) AS v(Id)",
                null,
                CommandType.Text,
                _logger);

            using CancellationTokenSource cts = new CancellationTokenSource();
            List<int> rows = new List<int>();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            {
                await foreach (int id in execution.QueryUnbufferedAsync<int>(cts.Token))
                {
                    rows.Add(id);
                    cts.Cancel();
                }
            });

            Assert.Equal(new[] { 1 }, rows);
        }

        [Fact]
        public async Task QueryUnbufferedAsync_SqlError()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            SqlExecution execution = new SqlExecution(context, "SELECT 1 / 0 AS BadValue", null, CommandType.Text, _logger);

            await Assert.ThrowsAsync<SqlException>(async () =>
            {
                await foreach (int _ in execution.QueryUnbufferedAsync<int>())
                {
                }
            });
        }

        private sealed class CountingLogger : Microsoft.Extensions.Logging.ILogger
        {
            public int LogCount { get; set; }

            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                LogCount++;
            }
        }

        [Fact]
        public async Task Execute_OwnedNoTransaction_DoesNotStartTransaction()
        {
            ExecutionContext context = new ExecutionContext(_connectionString) { BeginTransaction = false };
            SqlExecution execution = new SqlExecution(context, "SELECT @@TRANCOUNT", null, CommandType.Text, _logger);

            int tranCount = await execution.ExecuteScalar<int>();

            Assert.Equal(0, tranCount);
        }

        [Fact]
        public async Task Execute_OwnedTransaction_StartsTransaction()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            SqlExecution execution = new SqlExecution(context, "SELECT @@TRANCOUNT", null, CommandType.Text, _logger);

            int tranCount = await execution.ExecuteScalar<int>();

            Assert.Equal(1, tranCount);
        }

        [Fact]
        public async Task Execute_ExternalManager_WithoutPreOpenedConnection_OpensConnection()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
            using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);
            DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });

            int id = await new SqlExecution(context, tm, "SELECT @Id", dyn, CommandType.Text, _logger).ExecuteScalar<int>();

            Assert.Equal(CheckValue, id);
            Assert.Equal(ConnectionState.Open, con.Connection.State);
        }

        [Fact]
        public async Task Execute_ZombiedTransaction_DoesNotMaskOriginalSqlException()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            SqlExecution execution = new SqlExecution(
                context,
                "ROLLBACK TRANSACTION; RAISERROR('original error', 16, 1);",
                null,
                CommandType.Text,
                _logger);

            SqlException ex = await Assert.ThrowsAsync<SqlException>(() => execution.Execute());
            Assert.Contains("original error", ex.Message);
        }

        [Fact]
        public async Task SingleTransactionManager_Dispose_WithCompletedServerTransaction_DoesNotThrow()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
            SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);
            tm.BeginTransaction();

            await new SqlExecution(context, tm, "ROLLBACK TRANSACTION;", null, CommandType.Text, _logger).Execute();

            tm.Dispose();
        }

        [Fact]
        public void SqlConnectionProvider_ExternalConnection_NullThrowsArgumentNullException()
        {
            Assert.Throws<ArgumentNullException>(() => new SqlConnectionProvider((SqlConnection)null!, true, _logger));
        }

        [Fact]
        public async Task SqlConnectionProvider_ExternalConnection_UnsubscribesInfoMessageOnDispose()
        {
            CountingLogger spyLogger = new CountingLogger();
            await using SqlConnection sqlConnection = new SqlConnection(_connectionString);
            await sqlConnection.OpenAsync();

            using (SqlConnectionProvider provider = new SqlConnectionProvider(sqlConnection, true, spyLogger))
            {
                await using SqlCommand cmd1 = new SqlCommand("PRINT 'first'", sqlConnection);
                await cmd1.ExecuteNonQueryAsync();
                Assert.True(spyLogger.LogCount > 0);
            }

            spyLogger.LogCount = 0;
            await using SqlCommand cmd2 = new SqlCommand("PRINT 'second'", sqlConnection);
            await cmd2.ExecuteNonQueryAsync();

            Assert.Equal(0, spyLogger.LogCount);
            Assert.Equal(ConnectionState.Open, sqlConnection.State);
        }

        [Fact]
        public async Task QueryMultiple_NullLogger_DoesNotThrow()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            SqlExecution execution = new SqlExecution(context, "SELECT 1; SELECT 2;", null, CommandType.Text, null!);

            int first = 0;
            int second = 0;
            await execution.QueryMultiple(async reader =>
            {
                first = await reader.ReadSingleAsync<int>();
                second = await reader.ReadSingleAsync<int>();
            });

            Assert.Equal(1, first);
            Assert.Equal(2, second);
        }

        private sealed class CapturingLogger : Microsoft.Extensions.Logging.ILogger
        {
            public List<(LogLevel Level, string Message)> Entries { get; } = new List<(LogLevel, string)>();

            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                Entries.Add((logLevel, formatter(state, exception)));
            }
        }

        private sealed class ProfilerRow
        {
            public int Id { get; set; }
            public string? Name { get; set; }
            public decimal Price { get; set; }
        }

        private sealed class SpecialTypesRow
        {
            public Guid G { get; set; }
            public DateTime Dt { get; set; }
            public byte[]? Bin { get; set; }
            public bool FlagTrue { get; set; }
            public bool FlagFalse { get; set; }
            public int? NullInt { get; set; }
        }

        [Fact]
        public void SqlConnectionProvider_TraceLogs_DoNotExposePassword()
        {
            CapturingLogger logger = new CapturingLogger();
            string secret = "SuperSecretPassword123!";
            string connStr = $"Server=FMSOFTLAB\\S1SQLEXPRESS;Database=tempdb;User Id=fake;Password={secret};Connect Timeout=1;TrustServerCertificate=True";

            using SqlConnectionProvider provider = new SqlConnectionProvider(connStr, logger);
            Assert.Throws<SqlException>(() => provider.Open());

            Assert.Contains(logger.Entries, e => e.Level == LogLevel.Trace && e.Message.Contains("DataSource:", StringComparison.Ordinal));
            Assert.DoesNotContain(logger.Entries, e => e.Message.Contains(secret, StringComparison.Ordinal));
        }

        [Fact]
        public async Task SqlConnectionProvider_OnInfoMessage_BracesAndSeverity()
        {
            CapturingLogger capturingLogger = new CapturingLogger();
            ExecutionContext context = new ExecutionContext(_connectionString)
            {
                LogServerMessages = true,
                BeginTransaction = false
            };

            string jsonMsg = "{\"id\": 123}";
            await new SqlExecution(context, $"PRINT '{jsonMsg}';", null, CommandType.Text, capturingLogger).Execute();
            await new SqlExecution(context, $"PRINT '{jsonMsg}';", null, CommandType.Text, _logger).Execute();

            Assert.Contains(capturingLogger.Entries, e => e.Level == LogLevel.Debug && e.Message.Contains(jsonMsg, StringComparison.Ordinal));
            Assert.DoesNotContain(capturingLogger.Entries, e => e.Level == LogLevel.Error);
        }

        [Fact]
        public async Task BuildFinalQuery_Text_Parameterized_MatchesProfilerAndExecutesOnSqlServer()
        {
            string tsql = SqlHelperUtils.BuildFinalQuery(
                "SELECT @Id AS Id, @Name AS Name, @Price AS Price",
                new { Id = 42, Name = "O'Brien", Price = 19.95m },
                CommandType.Text);

            Assert.StartsWith("exec sp_executesql N'SELECT @Id AS Id, @Name AS Name, @Price AS Price',N'", tsql, StringComparison.Ordinal);
            Assert.Contains("@Id=42", tsql, StringComparison.Ordinal);
            Assert.Contains("@Name=N'O''Brien'", tsql, StringComparison.Ordinal);
            Assert.Contains("@Price=19.95", tsql, StringComparison.Ordinal);

            await using SqlConnection sqlConnection = new SqlConnection(_connectionString);
            ProfilerRow row = await sqlConnection.QuerySingleAsync<ProfilerRow>(tsql);

            Assert.Equal(42, row.Id);
            Assert.Equal("O'Brien", row.Name);
            Assert.Equal(19.95m, row.Price);
        }

        [Fact]
        public void BuildFinalQuery_StoredProcedure_DynamicParameters_MatchesProfiler()
        {
            DynamicParameters dyn = new DynamicParameters();
            dyn.Add("Name", new DbString { Value = "abc", IsAnsi = true, Length = 20 });
            dyn.Add("Total", dbType: DbType.Int32, direction: ParameterDirection.Output);

            string tsql = SqlHelperUtils.BuildFinalQuery("dbo.GetOrder", dyn, CommandType.StoredProcedure);

            Assert.Contains("declare @p1 int", tsql, StringComparison.Ordinal);
            Assert.Contains("set @p1=NULL", tsql, StringComparison.Ordinal);
            Assert.Contains("exec dbo.GetOrder @Name='abc',@Total=@p1 output", tsql, StringComparison.Ordinal);
            Assert.Contains("select @p1", tsql, StringComparison.Ordinal);
        }

        [Fact]
        public async Task BuildFinalQuery_DynamicParameters_WithOutputParam_WorksEndToEndWithTraceLogging()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            DynamicParameters dyn = new DynamicParameters();
            dyn.Add("InVal", 21);
            dyn.Add("OutVal", dbType: DbType.Int32, direction: ParameterDirection.Output);

            await new SqlExecution(context, "SET @OutVal = @InVal * 2;", dyn, CommandType.Text, _logger).Execute();

            Assert.Equal(42, dyn.Get<int>("OutVal"));
        }

        [Fact]
        public void BuildFinalQuery_CultureInvariant_DecimalFormatting()
        {
            CultureInfo originalCulture = CultureInfo.CurrentCulture;
            try
            {
                CultureInfo.CurrentCulture = new CultureInfo("el-GR");
                string tsql = SqlHelperUtils.BuildFinalQuery(
                    "SELECT @Amount, @Rate",
                    new { Amount = 12.34m, Rate = 3.5d },
                    CommandType.Text);

                Assert.Contains("@Amount=12.34", tsql, StringComparison.Ordinal);
                Assert.Contains("@Rate=3.5", tsql, StringComparison.Ordinal);
            }
            finally
            {
                CultureInfo.CurrentCulture = originalCulture;
            }
        }

        [Fact]
        public async Task BuildFinalQuery_SpecialTypes_GuidDateTimeBinaryNullBool()
        {
            Guid guid = Guid.Parse("11223344-5566-7788-99aa-bbccddeeff00");
            DateTime dt = new DateTime(2026, 12, 16, 14, 30, 15, 123);
            byte[] bin = new byte[] { 0xDE, 0xAD, 0xBE, 0xEF };

            DynamicParameters dyn = new DynamicParameters();
            dyn.Add("G", guid);
            dyn.Add("Dt", dt);
            dyn.Add("Bin", bin);
            dyn.Add("FlagTrue", true);
            dyn.Add("FlagFalse", false);
            dyn.Add("NullInt", null, DbType.Int32);

            string tsql = SqlHelperUtils.BuildFinalQuery(
                "SELECT @G AS G, @Dt AS Dt, @Bin AS Bin, @FlagTrue AS FlagTrue, @FlagFalse AS FlagFalse, @NullInt AS NullInt",
                dyn,
                CommandType.Text);

            await using SqlConnection sqlConnection = new SqlConnection(_connectionString);
            SpecialTypesRow row = await sqlConnection.QuerySingleAsync<SpecialTypesRow>(tsql);

            Assert.Equal(guid, row.G);
            Assert.Equal(dt, row.Dt);
            Assert.Equal(bin, row.Bin);
            Assert.True(row.FlagTrue);
            Assert.False(row.FlagFalse);
            Assert.Null(row.NullInt);
        }

        private sealed class SpResultRow
        {
            public int InputVal { get; set; }
            public int OutputVal { get; set; }
        }

        [Fact]
        public void ExecutionContextFactory_AllPresets_ReturnExpectedTimeoutsAndSettings()
        {
            ExecutionContextFactory factory = new ExecutionContextFactory(
                "Server=test;",
                IsolationLevel.Serializable,
                shortRunning: 15,
                longrunning: 900);

            (Func<IExecutionContext> GetContext, int ExpectedTimeout)[] cases =
            {
                (factory.GetShortRunning, 15),
                (factory.TenSeconds, 10),
                (factory.ThirtySeconds, 30),
                (factory.OneMinute, 60),
                (factory.FiveMinutes, 300),
                (factory.TenMinutes, 600),
                (factory.OneHour, 3600),
                (factory.TwoHours, 7200),
                (factory.ThreeHours, 10800),
                (factory.GetLongRunning, 900),
                (factory.GetForeverRunning, 0)
            };

            foreach (var testCase in cases)
            {
                IExecutionContext ctx = testCase.GetContext();
                Assert.Equal(testCase.ExpectedTimeout, ctx.CommandTimeout);
                Assert.Equal("Server=test;", ctx.ConnectionString);
                Assert.Equal(IsolationLevel.Serializable, ctx.IsolationLevel);
                Assert.True(ctx.BeginTransaction);
                Assert.False(ctx.LogServerMessages);
            }

            ExecutionContextFactory loggingFactory = new ExecutionContextFactory(
                "Server=test;",
                IsolationLevel.ReadCommitted,
                shortRunning: 5,
                longrunning: 120,
                transactionMode: TransactionMode.RollbackOnly,
                logServerMessages: true);
            IExecutionContext loggingCtx = loggingFactory.GetLongRunning();
            Assert.Equal(120, loggingCtx.CommandTimeout);
            Assert.Equal(TransactionMode.RollbackOnly, loggingCtx.TransactionMode);
            Assert.True(loggingCtx.LogServerMessages);
        }

        [Fact]
        public async Task StoredProcedure_DefaultConstructor_InputOutputAndReturnValue_Works()
        {
            string procName = $"dbo.sp_DataAccessTest_{Guid.NewGuid():N}";
            ExecutionContext ddlCtx = new ExecutionContext(_connectionString) { BeginTransaction = false };

            await new SqlExecution(
                ddlCtx,
                $@"CREATE PROCEDURE {procName}
    @InVal int,
    @OutVal int OUTPUT
AS
BEGIN
    SET @OutVal = @InVal * 3;
    SELECT @InVal AS InputVal, @OutVal AS OutputVal;
    RETURN 7;
END",
                null!,
                CommandType.Text,
                _logger).Execute();

            try
            {
                ExecutionContext spCtx = new ExecutionContext(_connectionString);
                DynamicParameters dyn = new DynamicParameters();
                dyn.Add("InVal", 14);
                dyn.Add("OutVal", dbType: DbType.Int32, direction: ParameterDirection.Output);
                dyn.Add("RetVal", dbType: DbType.Int32, direction: ParameterDirection.ReturnValue);

                SpResultRow? row = await new SqlExecution(spCtx, procName, dyn, _logger).FirstOrDefault<SpResultRow>();

                Assert.NotNull(row);
                Assert.Equal(14, row.InputVal);
                Assert.Equal(42, row.OutputVal);
                Assert.Equal(42, dyn.Get<int>("OutVal"));
                Assert.Equal(7, dyn.Get<int>("RetVal"));
            }
            finally
            {
                await new SqlExecution(ddlCtx, $"DROP PROCEDURE IF EXISTS {procName};", null!, CommandType.Text, _logger).Execute();
            }
        }

        [Fact]
        public async Task StoredProcedure_QueryUnbufferedAsync_StreamsRows()
        {
            string procName = $"dbo.sp_DataAccessStream_{Guid.NewGuid():N}";
            ExecutionContext ddlCtx = new ExecutionContext(_connectionString) { BeginTransaction = false };

            await new SqlExecution(
                ddlCtx,
                $@"CREATE PROCEDURE {procName}
    @Base int
AS
BEGIN
    SELECT @Base + 1 UNION ALL SELECT @Base + 2 UNION ALL SELECT @Base + 3;
END",
                null!,
                CommandType.Text,
                _logger).Execute();

            try
            {
                ExecutionContext spCtx = new ExecutionContext(_connectionString);
                List<int> rows = new List<int>();
                await foreach (int id in new SqlExecution(spCtx, procName, new { Base = 10 }, _logger).QueryUnbufferedAsync<int>())
                {
                    rows.Add(id);
                }

                Assert.Equal(new[] { 11, 12, 13 }, rows);
            }
            finally
            {
                await new SqlExecution(ddlCtx, $"DROP PROCEDURE IF EXISTS {procName};", null!, CommandType.Text, _logger).Execute();
            }
        }

        [Fact]
        public async Task StoredProcedure_TraceLog_EmitsProfilerExecSyntax()
        {
            string procName = $"dbo.sp_DataAccessLog_{Guid.NewGuid():N}";
            ExecutionContext ddlCtx = new ExecutionContext(_connectionString) { BeginTransaction = false };

            await new SqlExecution(
                ddlCtx,
                $@"CREATE PROCEDURE {procName}
    @InVal int
AS
BEGIN
    SELECT @InVal;
END",
                null!,
                CommandType.Text,
                _logger).Execute();

            try
            {
                CapturingLogger capturingLogger = new CapturingLogger();
                ExecutionContext spCtx = new ExecutionContext(_connectionString);
                int res = await new SqlExecution(spCtx, procName, new { InVal = 99 }, capturingLogger).ExecuteScalar<int>();

                Assert.Equal(99, res);
                Assert.Contains(
                    capturingLogger.Entries,
                    e => e.Level == LogLevel.Trace && e.Message.Contains($"exec {procName} @InVal=99", StringComparison.Ordinal));
            }
            finally
            {
                await new SqlExecution(ddlCtx, $"DROP PROCEDURE IF EXISTS {procName};", null!, CommandType.Text, _logger).Execute();
            }
        }

        private sealed class TvpRow
        {
            public int Id { get; set; }
            public string? Name { get; set; }
        }

        [Fact]
        public async Task BuildFinalQuery_InClause_AnonymousArray_ExpandsAndExecutesOnSqlServer()
        {
            string tsql = SqlHelperUtils.BuildFinalQuery(
                "SELECT v.Id FROM (VALUES (10), (20), (30), (40)) AS v(Id) WHERE v.Id IN @Ids ORDER BY v.Id",
                new { Ids = new[] { 10, 30 } },
                CommandType.Text);

            Assert.Contains("IN (@Ids1,@Ids2)", tsql, StringComparison.Ordinal);
            Assert.Contains("@Ids1=10", tsql, StringComparison.Ordinal);
            Assert.Contains("@Ids2=30", tsql, StringComparison.Ordinal);

            await using SqlConnection sqlConnection = new SqlConnection(_connectionString);
            List<int> rows = (await sqlConnection.QueryAsync<int>(tsql)).ToList();

            Assert.Equal(new[] { 10, 30 }, rows);
        }

        [Fact]
        public async Task BuildFinalQuery_InClause_DynamicParametersStringList_ExpandsAndExecutesOnSqlServer()
        {
            DynamicParameters dyn = new DynamicParameters();
            dyn.Add("Names", new List<string> { "Alice", "O'Brien" });

            string tsql = SqlHelperUtils.BuildFinalQuery(
                "SELECT v.Name FROM (VALUES (N'Alice'), (N'Bob'), (N'O''Brien')) AS v(Name) WHERE v.Name IN @Names ORDER BY v.Name",
                dyn,
                CommandType.Text);

            Assert.Contains("IN (@Names1,@Names2)", tsql, StringComparison.Ordinal);
            Assert.Contains("@Names1=N'Alice'", tsql, StringComparison.Ordinal);
            Assert.Contains("@Names2=N'O''Brien'", tsql, StringComparison.Ordinal);

            await using SqlConnection sqlConnection = new SqlConnection(_connectionString);
            List<string> rows = (await sqlConnection.QueryAsync<string>(tsql)).ToList();

            Assert.Equal(new[] { "Alice", "O'Brien" }, rows);
        }

        [Fact]
        public async Task BuildFinalQuery_InClause_EmptyList_ExpandsAndExecutesOnSqlServer()
        {
            string tsql = SqlHelperUtils.BuildFinalQuery(
                "SELECT v.Id FROM (VALUES (10), (20)) AS v(Id) WHERE v.Id IN @Ids",
                new { Ids = Array.Empty<int>() },
                CommandType.Text);

            Assert.Contains("SELECT @Ids WHERE 1 = 0", tsql, StringComparison.Ordinal);

            await using SqlConnection sqlConnection = new SqlConnection(_connectionString);
            List<int> rows = (await sqlConnection.QueryAsync<int>(tsql)).ToList();

            Assert.Empty(rows);
        }

        [Fact]
        public async Task BuildFinalQuery_TvpDataTable_Text_MatchesProfilerAndExecutesOnSqlServer()
        {
            string typeName = $"dbo.TvpTest_{Guid.NewGuid():N}";
            ExecutionContext ddlCtx = new ExecutionContext(_connectionString) { BeginTransaction = false };
            await new SqlExecution(
                ddlCtx,
                $"CREATE TYPE {typeName} AS TABLE (Id int NOT NULL, Name nvarchar(50) NULL);",
                null!,
                CommandType.Text,
                _logger).Execute();

            try
            {
                DataTable dt = new DataTable();
                dt.Columns.Add("Id", typeof(int));
                dt.Columns.Add("Name", typeof(string));
                dt.Rows.Add(1, "Alice");
                dt.Rows.Add(2, "O'Brien");
                dt.Rows.Add(3, DBNull.Value);

                string tsql = SqlHelperUtils.BuildFinalQuery(
                    "SELECT Id, Name FROM @Items ORDER BY Id",
                    new { Items = dt.AsTableValuedParameter(typeName) },
                    CommandType.Text);

                Assert.Contains($"declare @p1 {typeName}", tsql, StringComparison.Ordinal);
                Assert.Contains("insert into @p1 values(1,N'Alice')", tsql, StringComparison.Ordinal);
                Assert.Contains("insert into @p1 values(2,N'O''Brien')", tsql, StringComparison.Ordinal);
                Assert.Contains("insert into @p1 values(3,NULL)", tsql, StringComparison.Ordinal);
                Assert.Contains($"N'@Items {typeName} READONLY'", tsql, StringComparison.Ordinal);
                Assert.Contains("@Items=@p1", tsql, StringComparison.Ordinal);
                Assert.DoesNotContain("select @p1", tsql, StringComparison.Ordinal);

                await using SqlConnection sqlConnection = new SqlConnection(_connectionString);
                List<TvpRow> rows = (await sqlConnection.QueryAsync<TvpRow>(tsql)).ToList();

                Assert.Equal(3, rows.Count);
                Assert.Equal(1, rows[0].Id);
                Assert.Equal("Alice", rows[0].Name);
                Assert.Equal(2, rows[1].Id);
                Assert.Equal("O'Brien", rows[1].Name);
                Assert.Equal(3, rows[2].Id);
                Assert.Null(rows[2].Name);
            }
            finally
            {
                await new SqlExecution(ddlCtx, $"DROP TYPE IF EXISTS {typeName};", null!, CommandType.Text, _logger).Execute();
            }
        }

        [Fact]
        public async Task BuildFinalQuery_TvpDataTable_StoredProcedure_MatchesProfilerAndExecutesOnSqlServer()
        {
            string suffix = Guid.NewGuid().ToString("N");
            string typeName = $"dbo.TvpSpType_{suffix}";
            string procName = $"dbo.sp_TvpTest_{suffix}";
            ExecutionContext ddlCtx = new ExecutionContext(_connectionString) { BeginTransaction = false };

            await new SqlExecution(
                ddlCtx,
                $"CREATE TYPE {typeName} AS TABLE (Id int NOT NULL, Name nvarchar(50) NULL);",
                null!,
                CommandType.Text,
                _logger).Execute();

            try
            {
                await new SqlExecution(
                    ddlCtx,
                    $@"CREATE PROCEDURE {procName}
    @Items {typeName} READONLY
AS
BEGIN
    SELECT Id, Name FROM @Items ORDER BY Id;
END",
                    null!,
                    CommandType.Text,
                    _logger).Execute();

                DataTable dt = new DataTable();
                dt.Columns.Add("Id", typeof(int));
                dt.Columns.Add("Name", typeof(string));
                dt.Rows.Add(10, "Ten");
                dt.Rows.Add(20, "Twenty");

                DynamicParameters dyn = new DynamicParameters();
                dyn.Add("Items", dt.AsTableValuedParameter(typeName));

                string tsql = SqlHelperUtils.BuildFinalQuery(procName, dyn, CommandType.StoredProcedure);

                Assert.Contains($"declare @p1 {typeName}", tsql, StringComparison.Ordinal);
                Assert.Contains("insert into @p1 values(10,N'Ten')", tsql, StringComparison.Ordinal);
                Assert.Contains("insert into @p1 values(20,N'Twenty')", tsql, StringComparison.Ordinal);
                Assert.Contains($"exec {procName} @Items=@p1", tsql, StringComparison.Ordinal);

                await using SqlConnection sqlConnection = new SqlConnection(_connectionString);
                List<TvpRow> rows = (await sqlConnection.QueryAsync<TvpRow>(tsql)).ToList();

                Assert.Equal(2, rows.Count);
                Assert.Equal(10, rows[0].Id);
                Assert.Equal("Ten", rows[0].Name);
                Assert.Equal(20, rows[1].Id);
                Assert.Equal("Twenty", rows[1].Name);
            }
            finally
            {
                await new SqlExecution(ddlCtx, $"DROP PROCEDURE IF EXISTS {procName};", null!, CommandType.Text, _logger).Execute();
                await new SqlExecution(ddlCtx, $"DROP TYPE IF EXISTS {typeName};", null!, CommandType.Text, _logger).Execute();
            }
        }

        [Fact]
        public void BuildFinalQuery_TvpSqlDataRecordList_AndEmptyTvp_MatchesProfiler()
        {
            SqlMetaData[] meta =
            {
                new SqlMetaData("Id", SqlDbType.Int),
                new SqlMetaData("Code", SqlDbType.VarChar, 20)
            };
            SqlDataRecord record = new SqlDataRecord(meta);
            record.SetInt32(0, 7);
            record.SetString(1, "ansi");

            List<SqlDataRecord> records = new List<SqlDataRecord> { record };
            string recSql = SqlHelperUtils.BuildFinalQuery(
                "dbo.UseRec",
                new { Items = records.AsTableValuedParameter("dbo.RecType") },
                CommandType.StoredProcedure);

            Assert.Contains("declare @p1 dbo.RecType", recSql, StringComparison.Ordinal);
            Assert.Contains("insert into @p1 values(7,'ansi')", recSql, StringComparison.Ordinal);
            Assert.Contains("exec dbo.UseRec @Items=@p1", recSql, StringComparison.Ordinal);

            DataTable emptyDt = new DataTable();
            emptyDt.Columns.Add("Id", typeof(int));
            string emptySql = SqlHelperUtils.BuildFinalQuery(
                "dbo.UseEmpty",
                new { Items = emptyDt.AsTableValuedParameter("dbo.EmptyType") },
                CommandType.StoredProcedure);

            Assert.Contains("declare @p1 dbo.EmptyType", emptySql, StringComparison.Ordinal);
            Assert.Contains("exec dbo.UseEmpty @Items=@p1", emptySql, StringComparison.Ordinal);
            Assert.DoesNotContain("insert into", emptySql, StringComparison.Ordinal);
        }

        [Fact]
        public async Task SqlConnectionProvider_EmptyConnectionString_ThrowsInvalidOperationException()
        {
            foreach (string connStr in new[] { "", "   " })
            {
                await using SqlConnectionProvider provider = new SqlConnectionProvider(connStr, _logger);

                InvalidOperationException openEx = Assert.Throws<InvalidOperationException>(() => provider.Open());
                Assert.Equal("No connection string defined.", openEx.Message);

                InvalidOperationException openAsyncEx = await Assert.ThrowsAsync<InvalidOperationException>(() => provider.OpenAsync());
                Assert.Equal("No connection string defined.", openAsyncEx.Message);

                InvalidOperationException closeEx = Assert.Throws<InvalidOperationException>(() => provider.Close());
                Assert.Equal("No connection string defined.", closeEx.Message);

                InvalidOperationException closeAsyncEx = await Assert.ThrowsAsync<InvalidOperationException>(() => provider.CloseAsync());
                Assert.Equal("No connection string defined.", closeAsyncEx.Message);
            }
        }
    }
}
