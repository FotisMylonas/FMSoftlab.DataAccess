using Dapper;
using FMSoftlab.DataAccess;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading.Tasks;
using ExecutionContext = FMSoftlab.DataAccess.ExecutionContext;

namespace FMSoftlab.DataAccess.Tests
{
    public class TransactionTests
    {
        private readonly string _connectionString = TestConfig.ConnectionString;
        private readonly Microsoft.Extensions.Logging.ILogger _logger = NullLogger.Instance;

        private sealed class TxRow
        {
            public int Id { get; set; }
            public string? Val { get; set; }
        }

        private sealed class WorkerSeqRow
        {
            public int WorkerId { get; set; }
            public int Seq { get; set; }
        }

        private async Task<string> CreateTempDbTableAsync(string columnsDefinition)
        {
            string tableName = $"dbo.TxTest_{Guid.NewGuid():N}";
            ExecutionContext ctx = new ExecutionContext(_connectionString) { BeginTransaction = false };
            await new SqlExecution(ctx, $"CREATE TABLE {tableName} ({columnsDefinition});", null!, CommandType.Text, _logger).Execute();
            return tableName;
        }

        private async Task DropTableIfExistsAsync(string tableName)
        {
            ExecutionContext ctx = new ExecutionContext(_connectionString) { BeginTransaction = false };
            await new SqlExecution(ctx, $"DROP TABLE IF EXISTS {tableName};", null!, CommandType.Text, _logger).Execute();
        }

        private async Task<List<int>> QueryIdsOnFreshConnectionAsync(string tableName)
        {
            ExecutionContext ctx = new ExecutionContext(_connectionString) { BeginTransaction = false };
            IEnumerable<int> rows = await new SqlExecution(ctx, $"SELECT Id FROM {tableName} ORDER BY Id;", null!, CommandType.Text, _logger).Query<int>();
            return rows.ToList();
        }

        private async Task<List<TxRow>> QueryTxRowsOnFreshConnectionAsync(string tableName)
        {
            ExecutionContext ctx = new ExecutionContext(_connectionString) { BeginTransaction = false };
            IEnumerable<TxRow> rows = await new SqlExecution(ctx, $"SELECT Id, Val FROM {tableName} ORDER BY Id;", null!, CommandType.Text, _logger).Query<TxRow>();
            return rows.ToList();
        }

        #region A. Multi-Statement Transactions (Atomicity, Commit, Rollback, Dispose)

        [Fact]
        public async Task SingleTransaction_MultipleStatements_CommitPersistsAllChanges()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY, Val nvarchar(50) NOT NULL");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString);
                using (ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger))
                using (SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger))
                {
                    tm.BeginTransaction();

                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id, Val) VALUES (1, N'one');", null!, CommandType.Text, _logger).Execute();
                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id, Val) VALUES (2, N'two');", null!, CommandType.Text, _logger).Execute();
                    await new SqlExecution(context, tm, $"UPDATE {table} SET Val = N'one-updated' WHERE Id = 1;", null!, CommandType.Text, _logger).Execute();

                    List<TxRow> queryRows = (await new SqlExecution(context, tm, $"SELECT Id, Val FROM {table} ORDER BY Id;", null!, CommandType.Text, _logger).Query<TxRow>()).ToList();

                    List<int> streamedIds = new List<int>();
                    await foreach (int id in new SqlExecution(context, tm, $"SELECT Id FROM {table} ORDER BY Id;", null!, CommandType.Text, _logger).QueryUnbufferedAsync<int>())
                    {
                        streamedIds.Add(id);
                    }

                    int multiCount = 0;
                    string? multiVal = null;
                    await new SqlExecution(context, tm, $"SELECT COUNT(*) FROM {table}; SELECT Val FROM {table} WHERE Id = 2;", null!, CommandType.Text, _logger)
                        .QueryMultiple(async reader =>
                        {
                            multiCount = await reader.ReadSingleAsync<int>();
                            multiVal = await reader.ReadSingleAsync<string>();
                        });

                    Assert.Equal(2, queryRows.Count);
                    Assert.Equal("one-updated", queryRows[0].Val);
                    Assert.Equal(new[] { 1, 2 }, streamedIds);
                    Assert.Equal(2, multiCount);
                    Assert.Equal("two", multiVal);

                    tm.Commit();
                }

                List<TxRow> persisted = await QueryTxRowsOnFreshConnectionAsync(table);
                Assert.Equal(2, persisted.Count);
                Assert.Equal(1, persisted[0].Id);
                Assert.Equal("one-updated", persisted[0].Val);
                Assert.Equal(2, persisted[1].Id);
                Assert.Equal("two", persisted[1].Val);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task SingleTransaction_MultipleStatements_RollbackRevertsAllChanges()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY, Val nvarchar(50) NOT NULL");
            try
            {
                ExecutionContext seedCtx = new ExecutionContext(_connectionString) { BeginTransaction = false };
                await new SqlExecution(seedCtx, $"INSERT INTO {table}(Id, Val) VALUES (1, N'initial');", null!, CommandType.Text, _logger).Execute();

                ExecutionContext context = new ExecutionContext(_connectionString);
                using (ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger))
                using (SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger))
                {
                    tm.BeginTransaction();

                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id, Val) VALUES (2, N'second');", null!, CommandType.Text, _logger).Execute();
                    await new SqlExecution(context, tm, $"UPDATE {table} SET Val = N'modified' WHERE Id = 1;", null!, CommandType.Text, _logger).Execute();

                    List<TxRow> inTx = (await new SqlExecution(context, tm, $"SELECT Id, Val FROM {table} ORDER BY Id;", null!, CommandType.Text, _logger).Query<TxRow>()).ToList();
                    Assert.Equal(2, inTx.Count);
                    Assert.Equal("modified", inTx[0].Val);

                    tm.Rollback();
                }

                List<TxRow> persisted = await QueryTxRowsOnFreshConnectionAsync(table);
                Assert.Single(persisted);
                Assert.Equal(1, persisted[0].Id);
                Assert.Equal("initial", persisted[0].Val);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task SingleTransaction_MultipleStatements_ErrorMidway_RollbackRevertsEarlierStatements()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString);
                using (ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger))
                using (SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger))
                {
                    tm.BeginTransaction();
                    try
                    {
                        await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (1);", null!, CommandType.Text, _logger).Execute();
                        await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (2);", null!, CommandType.Text, _logger).Execute();
                        await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (1);", null!, CommandType.Text, _logger).Execute();
                        tm.Commit();
                        Assert.Fail("Expected SqlException on duplicate primary key.");
                    }
                    catch (SqlException)
                    {
                        tm.Rollback();
                    }
                }

                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Empty(persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task SingleTransaction_DisposeWithoutCommit_ImplicitlyRollsBackAllChanges()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString);
                using (ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger))
                using (SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger))
                {
                    tm.BeginTransaction();
                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (1);", null!, CommandType.Text, _logger).Execute();
                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (2);", null!, CommandType.Text, _logger).Execute();
                }

                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Empty(persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        #endregion

        #region B. Sequential Reuse & Manager Idempotency

        [Fact]
        public async Task SingleTransactionManager_SequentialTransactionsOnSameConnection_CommitThenRollbackThenCommit()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString);
                using (ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger))
                using (SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger))
                {
                    tm.BeginTransaction();
                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (1);", null!, CommandType.Text, _logger).Execute();
                    tm.Commit();

                    await tm.BeginTransactionAsync();
                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (2);", null!, CommandType.Text, _logger).Execute();
                    tm.Rollback();

                    tm.BeginTransaction();
                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (3);", null!, CommandType.Text, _logger).Execute();
                    tm.Commit();
                }

                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Equal(new[] { 1, 3 }, persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task SingleTransactionManager_BeginTransaction_IdempotentWithinActiveTransaction()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
            using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);

            IDbTransaction tx1 = tm.BeginTransaction();
            IDbTransaction tx2 = await tm.BeginTransactionAsync();

            int tranCount = await new SqlExecution(context, tm, "SELECT @@TRANCOUNT;", null!, CommandType.Text, _logger).ExecuteScalar<int>();
            tm.Rollback();

            Assert.Same(tx1, tx2);
            Assert.Equal(1, tranCount);
        }

        [Fact]
        public async Task SingleTransactionManager_CommitAndRollbackWhenNoTransaction_AreNoOps()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
            using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);

            tm.Commit();
            tm.Rollback();

            tm.BeginTransaction();
            await new SqlExecution(context, tm, "SELECT 1;", null!, CommandType.Text, _logger).ExecuteScalar<int>();
            tm.Commit();

            tm.Commit();
            tm.Rollback();
        }

        #endregion

        #region C. Isolation Levels & Cross-Connection Visibility

        [Fact]
        public async Task IsolationLevel_ReadUncommitted_ReadsUncommittedChangesFromAnotherTransaction()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext writerCtx = new ExecutionContext(_connectionString, 30, IsolationLevel.ReadCommitted);
                ExecutionContext readerCtx = new ExecutionContext(_connectionString, 30, IsolationLevel.ReadUncommitted);

                using ISqlConnectionProvider writerCon = new SqlConnectionProvider(writerCtx.ConnectionString, _logger);
                using SingleTransactionManager writerTm = new SingleTransactionManager(writerCon, writerCtx, _logger);
                await writerTm.BeginTransactionAsync();

                await new SqlExecution(writerCtx, writerTm, $"INSERT INTO {table}(Id) VALUES (100);", null!, CommandType.Text, _logger).Execute();

                List<int> dirtyRows = (await new SqlExecution(readerCtx, $"SELECT Id FROM {table};", null!, CommandType.Text, _logger).Query<int>()).ToList();
                Assert.Equal(new[] { 100 }, dirtyRows);

                writerTm.Rollback();

                List<int> afterRollbackRows = (await new SqlExecution(readerCtx, $"SELECT Id FROM {table};", null!, CommandType.Text, _logger).Query<int>()).ToList();
                Assert.Empty(afterRollbackRows);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task IsolationLevel_ReadCommitted_BlocksUntilWriterCommits()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext writerCtx = new ExecutionContext(_connectionString, 30, IsolationLevel.ReadCommitted);
                ExecutionContext readerCtx = new ExecutionContext(_connectionString, 30, IsolationLevel.ReadCommitted);

                using ISqlConnectionProvider writerCon = new SqlConnectionProvider(writerCtx.ConnectionString, _logger);
                using SingleTransactionManager writerTm = new SingleTransactionManager(writerCon, writerCtx, _logger);
                await writerTm.BeginTransactionAsync();

                await new SqlExecution(writerCtx, writerTm, $"INSERT INTO {table}(Id) VALUES (100);", null!, CommandType.Text, _logger).Execute();

                Task<List<int>> readerTask = Task.Run(async () =>
                    (await new SqlExecution(readerCtx, $"SELECT Id FROM {table};", null!, CommandType.Text, _logger).Query<int>()).ToList());

                await Task.Delay(150);
                Assert.False(readerTask.IsCompleted);

                writerTm.Commit();

                List<int> readRows = await readerTask;
                Assert.Equal(new[] { 100 }, readRows);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Theory]
        [InlineData(IsolationLevel.ReadUncommitted, 1)]
        [InlineData(IsolationLevel.ReadCommitted, 2)]
        [InlineData(IsolationLevel.RepeatableRead, 3)]
        [InlineData(IsolationLevel.Serializable, 4)]
        public async Task IsolationLevel_PropagatedToSqlServer_VerifiedViaDmExecSessions(IsolationLevel iso, int expectedSqlLevel)
        {
            ExecutionContext context = new ExecutionContext(_connectionString, 30, iso);
            int actualLevel = await new SqlExecution(
                context,
                "SELECT transaction_isolation_level FROM sys.dm_exec_sessions WHERE session_id = @@SPID;",
                null!,
                CommandType.Text,
                _logger).ExecuteScalar<int>();

            Assert.Equal(expectedSqlLevel, actualLevel);
        }

        #endregion

        #region D. Parallel / Concurrent Transactions

        [Fact]
        public async Task ParallelTransactions_IndependentTransactions_InsertAndCommitConcurrently()
        {
            string table = await CreateTempDbTableAsync("WorkerId int NOT NULL, Seq int NOT NULL, CONSTRAINT PK_Tx PRIMARY KEY (WorkerId, Seq)");
            try
            {
                Task[] workers = Enumerable.Range(0, 10).Select(workerId => Task.Run(async () =>
                {
                    ExecutionContext context = new ExecutionContext(_connectionString);
                    using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
                    using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);
                    await tm.BeginTransactionAsync();

                    for (int seq = 1; seq <= 10; seq++)
                    {
                        await new SqlExecution(
                            context,
                            tm,
                            $"INSERT INTO {table}(WorkerId, Seq) VALUES (@WorkerId, @Seq);",
                            new { WorkerId = workerId, Seq = seq },
                            CommandType.Text,
                            _logger).Execute();
                    }

                    tm.Commit();
                })).ToArray();

                await Task.WhenAll(workers);

                ExecutionContext verifyCtx = new ExecutionContext(_connectionString) { BeginTransaction = false };
                List<WorkerSeqRow> allRows = (await new SqlExecution(
                    verifyCtx,
                    $"SELECT WorkerId, Seq FROM {table} ORDER BY WorkerId, Seq;",
                    null!,
                    CommandType.Text,
                    _logger).Query<WorkerSeqRow>()).ToList();

                Assert.Equal(100, allRows.Count);
                for (int w = 0; w < 10; w++)
                {
                    int[] seqs = allRows.Where(r => r.WorkerId == w).Select(r => r.Seq).ToArray();
                    Assert.Equal(Enumerable.Range(1, 10).ToArray(), seqs);
                }
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task ParallelTransactions_MixedCommitAndRollback_OnlyCommittedPersist()
        {
            string table = await CreateTempDbTableAsync("WorkerId int NOT NULL, Seq int NOT NULL, CONSTRAINT PK_Tx PRIMARY KEY (WorkerId, Seq)");
            try
            {
                Task[] workers = Enumerable.Range(0, 10).Select(workerId => Task.Run(async () =>
                {
                    ExecutionContext context = new ExecutionContext(_connectionString);
                    using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
                    using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);
                    await tm.BeginTransactionAsync();

                    for (int seq = 1; seq <= 5; seq++)
                    {
                        await new SqlExecution(
                            context,
                            tm,
                            $"INSERT INTO {table}(WorkerId, Seq) VALUES (@WorkerId, @Seq);",
                            new { WorkerId = workerId, Seq = seq },
                            CommandType.Text,
                            _logger).Execute();
                    }

                    if (workerId % 2 == 0)
                        tm.Commit();
                    else
                        tm.Rollback();
                })).ToArray();

                await Task.WhenAll(workers);

                ExecutionContext verifyCtx = new ExecutionContext(_connectionString) { BeginTransaction = false };
                List<WorkerSeqRow> allRows = (await new SqlExecution(
                    verifyCtx,
                    $"SELECT WorkerId, Seq FROM {table} ORDER BY WorkerId, Seq;",
                    null!,
                    CommandType.Text,
                    _logger).Query<WorkerSeqRow>()).ToList();

                Assert.Equal(25, allRows.Count);
                Assert.All(allRows, r => Assert.Equal(0, r.WorkerId % 2));
                Assert.Equal(new[] { 0, 2, 4, 6, 8 }, allRows.Select(r => r.WorkerId).Distinct().OrderBy(x => x).ToArray());
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task ParallelTransactions_ConcurrentWritesAndStreamingReads_Succeed()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext seedCtx = new ExecutionContext(_connectionString) { BeginTransaction = false };
                for (int i = 1; i <= 20; i++)
                {
                    await new SqlExecution(seedCtx, $"INSERT INTO {table}(Id) VALUES (@Id);", new { Id = i }, CommandType.Text, _logger).Execute();
                }

                Task[] writerTasks = Enumerable.Range(0, 5).Select(w => Task.Run(async () =>
                {
                    ExecutionContext context = new ExecutionContext(_connectionString);
                    using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
                    using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);
                    await tm.BeginTransactionAsync();

                    int start = 100 + w * 10;
                    for (int offset = 0; offset < 5; offset++)
                    {
                        await new SqlExecution(
                            context,
                            tm,
                            $"INSERT INTO {table}(Id) VALUES (@Id);",
                            new { Id = start + offset },
                            CommandType.Text,
                            _logger).Execute();
                    }

                    tm.Commit();
                })).ToArray();

                Task<List<int>>[] readerTasks = Enumerable.Range(0, 5).Select(_ => Task.Run(async () =>
                {
                    ExecutionContext readCtx = new ExecutionContext(_connectionString, 30, IsolationLevel.ReadUncommitted);
                    SqlExecution exec = new SqlExecution(readCtx, $"SELECT Id FROM {table} ORDER BY Id;", null!, CommandType.Text, _logger);
                    List<int> items = new List<int>();
                    await foreach (int id in exec.QueryUnbufferedAsync<int>())
                    {
                        items.Add(id);
                    }
                    return items;
                })).ToArray();

                await Task.WhenAll(writerTasks);
                List<int>[] readerResults = await Task.WhenAll(readerTasks);

                Assert.All(readerResults, r => Assert.True(r.Count >= 20));
                List<int> finalIds = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Equal(45, finalIds.Count);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task ParallelTransactions_Deadlock_VictimReceivesSqlException1205AndSurvivorCommits()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY, Val int NOT NULL");
            try
            {
                ExecutionContext seedCtx = new ExecutionContext(_connectionString) { BeginTransaction = false };
                await new SqlExecution(seedCtx, $"INSERT INTO {table}(Id, Val) VALUES (1, 0), (2, 0);", null!, CommandType.Text, _logger).Execute();

                TaskCompletionSource tx1Locked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                TaskCompletionSource tx2Locked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                async Task<(bool Committed, int? SqlErrorNumber, int TxValue)> RunDeadlockWorkerAsync(
                    int firstId,
                    int secondId,
                    int txValue,
                    TaskCompletionSource ownSignal,
                    Task peerSignal)
                {
                    ExecutionContext context = new ExecutionContext(_connectionString);
                    using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
                    using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);
                    await tm.BeginTransactionAsync();

                    try
                    {
                        await new SqlExecution(context, tm, $"UPDATE {table} SET Val = @Val WHERE Id = @Id;", new { Val = txValue, Id = firstId }, CommandType.Text, _logger).Execute();
                        ownSignal.TrySetResult();
                        await peerSignal;

                        await new SqlExecution(context, tm, $"UPDATE {table} SET Val = @Val WHERE Id = @Id;", new { Val = txValue, Id = secondId }, CommandType.Text, _logger).Execute();
                        tm.Commit();
                        return (true, null, txValue);
                    }
                    catch (SqlException ex)
                    {
                        ownSignal.TrySetResult();
                        try
                        {
                            tm.Rollback();
                        }
                        catch
                        {
                        }
                        return (false, ex.Number, txValue);
                    }
                }

                Task<(bool Committed, int? SqlErrorNumber, int TxValue)> task1 = RunDeadlockWorkerAsync(1, 2, 1, tx1Locked, tx2Locked.Task);
                Task<(bool Committed, int? SqlErrorNumber, int TxValue)> task2 = RunDeadlockWorkerAsync(2, 1, 2, tx2Locked, tx1Locked.Task);

                var results = await Task.WhenAll(task1, task2);

                var winner = Assert.Single(results, r => r.Committed);
                var victim = Assert.Single(results, r => !r.Committed);
                Assert.Equal(1205, victim.SqlErrorNumber);

                ExecutionContext verifyCtx = new ExecutionContext(_connectionString) { BeginTransaction = false };
                List<int> vals = (await new SqlExecution(verifyCtx, $"SELECT Val FROM {table} ORDER BY Id;", null!, CommandType.Text, _logger).Query<int>()).ToList();
                Assert.Equal(new[] { winner.TxValue, winner.TxValue }, vals);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        #endregion

        #region E. Owned Execution & Streaming Transaction Semantics

        [Fact]
        public async Task OwnedExecution_BeginTransactionTrue_MultiStatementBatch_RollsBackOnFailure()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString) { BeginTransaction = true };
                SqlExecution execution = new SqlExecution(
                    context,
                    $"INSERT INTO {table}(Id) VALUES (1); INSERT INTO {table}(Id) VALUES (1);",
                    null!,
                    CommandType.Text,
                    _logger);

                await Assert.ThrowsAsync<SqlException>(() => execution.Execute());

                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Empty(persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task OwnedExecution_BeginTransactionFalse_MultiStatementBatch_DoesNotRollBackEarlierStatement()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString) { BeginTransaction = false };
                SqlExecution execution = new SqlExecution(
                    context,
                    $"INSERT INTO {table}(Id) VALUES (1); INSERT INTO {table}(Id) VALUES (1);",
                    null!,
                    CommandType.Text,
                    _logger);

                await Assert.ThrowsAsync<SqlException>(() => execution.Execute());

                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Equal(new[] { 1 }, persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task OwnedStreaming_EarlyBreakAfterWrite_RollsBackOwnedTransaction()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString) { BeginTransaction = true };
                SqlExecution execution = new SqlExecution(
                    context,
                    $"INSERT INTO {table}(Id) VALUES (1), (2), (3); SELECT Id FROM {table} ORDER BY Id;",
                    null!,
                    CommandType.Text,
                    _logger);

                List<int> read = new List<int>();
                await foreach (int id in execution.QueryUnbufferedAsync<int>())
                {
                    read.Add(id);
                    break;
                }

                Assert.Equal(new[] { 1 }, read);
                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Empty(persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task OwnedStreaming_FullEnumerationAfterWrite_CommitsOwnedTransaction()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString) { BeginTransaction = true };
                SqlExecution execution = new SqlExecution(
                    context,
                    $"INSERT INTO {table}(Id) VALUES (1), (2), (3); SELECT Id FROM {table} ORDER BY Id;",
                    null!,
                    CommandType.Text,
                    _logger);

                List<int> read = new List<int>();
                await foreach (int id in execution.QueryUnbufferedAsync<int>())
                {
                    read.Add(id);
                }

                Assert.Equal(new[] { 1, 2, 3 }, read);
                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Equal(new[] { 1, 2, 3 }, persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        #endregion

        #region F. TransactionMode & RollbackOnly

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

        [Fact]
        public void ExecutionContext_TransactionMode_SyncsWithBeginTransaction_AndFactory()
        {
            ExecutionContext defaultCtx = new ExecutionContext(_connectionString);
            Assert.Equal(TransactionMode.Commit, defaultCtx.TransactionMode);
            Assert.True(defaultCtx.BeginTransaction);

            ExecutionContext noneCtx = new ExecutionContext(_connectionString, 30, IsolationLevel.ReadCommitted, false);
            Assert.Equal(TransactionMode.None, noneCtx.TransactionMode);
            Assert.False(noneCtx.BeginTransaction);

            ExecutionContext rollbackCtx = new ExecutionContext(_connectionString, 30, IsolationLevel.ReadCommitted, TransactionMode.RollbackOnly);
            Assert.Equal(TransactionMode.RollbackOnly, rollbackCtx.TransactionMode);
            Assert.True(rollbackCtx.BeginTransaction);

            rollbackCtx.BeginTransaction = false;
            Assert.Equal(TransactionMode.None, rollbackCtx.TransactionMode);
            rollbackCtx.BeginTransaction = true;
            Assert.Equal(TransactionMode.Commit, rollbackCtx.TransactionMode);

            ExecutionContextFactory factory = new ExecutionContextFactory(
                _connectionString,
                IsolationLevel.ReadCommitted,
                shortRunning: 10,
                longrunning: 600,
                transactionMode: TransactionMode.RollbackOnly);
            IExecutionContext factoryCtx = factory.GetShortRunning();
            Assert.Equal(TransactionMode.RollbackOnly, factoryCtx.TransactionMode);
            Assert.True(factoryCtx.BeginTransaction);
        }

        [Fact]
        public async Task RollbackOnly_OwnedExecute_AccidentalInsertAndUpdate_AreRolledBackWithoutWarningLogs()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY, Val nvarchar(50) NOT NULL");
            try
            {
                ExecutionContext seedCtx = new ExecutionContext(_connectionString) { BeginTransaction = false };
                await new SqlExecution(seedCtx, $"INSERT INTO {table}(Id, Val) VALUES (1, N'initial');", null!, CommandType.Text, _logger).Execute();

                CapturingLogger capturingLogger = new CapturingLogger();
                ExecutionContext rollbackCtx = new ExecutionContext(_connectionString, 30, IsolationLevel.ReadCommitted, TransactionMode.RollbackOnly);

                await new SqlExecution(
                    rollbackCtx,
                    $"INSERT INTO {table}(Id, Val) VALUES (2, N'bad'); UPDATE {table} SET Val = N'corrupted' WHERE Id = 1;",
                    null!,
                    CommandType.Text,
                    capturingLogger).Execute();

                Assert.Contains(capturingLogger.Entries, e => e.Level == LogLevel.Trace && e.Message.Contains("RollbackOnly", StringComparison.Ordinal));
                Assert.DoesNotContain(capturingLogger.Entries, e => e.Level == LogLevel.Warning);

                List<TxRow> persisted = await QueryTxRowsOnFreshConnectionAsync(table);
                Assert.Single(persisted);
                Assert.Equal(1, persisted[0].Id);
                Assert.Equal("initial", persisted[0].Val);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task RollbackOnly_OwnedQuery_SeesInTransactionStateThenRollsBack()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext rollbackCtx = new ExecutionContext(_connectionString)
                {
                    TransactionMode = TransactionMode.RollbackOnly
                };

                var rows = (await new SqlExecution(
                    rollbackCtx,
                    $"INSERT INTO {table}(Id) VALUES (99); SELECT Id, @@TRANCOUNT AS TranCount FROM {table};",
                    null!,
                    CommandType.Text,
                    _logger).Query<(int Id, int TranCount)>()).ToList();

                var row = Assert.Single(rows);
                Assert.Equal(99, row.Id);
                Assert.Equal(1, row.TranCount);

                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Empty(persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task RollbackOnly_OwnedStreaming_FullEnumerationAfterWrite_RollsBackWithoutWarningLogs()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                CapturingLogger capturingLogger = new CapturingLogger();
                ExecutionContext rollbackCtx = new ExecutionContext(_connectionString, 30, IsolationLevel.ReadCommitted, TransactionMode.RollbackOnly);

                SqlExecution execution = new SqlExecution(
                    rollbackCtx,
                    $"INSERT INTO {table}(Id) VALUES (1), (2), (3); SELECT Id FROM {table} ORDER BY Id;",
                    null!,
                    CommandType.Text,
                    capturingLogger);

                List<int> streamed = new List<int>();
                await foreach (int id in execution.QueryUnbufferedAsync<int>())
                {
                    streamed.Add(id);
                }

                Assert.Equal(new[] { 1, 2, 3 }, streamed);
                Assert.DoesNotContain(capturingLogger.Entries, e => e.Level == LogLevel.Warning);

                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Empty(persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task RollbackOnly_ExplicitManager_CommitAndCommitAsync_RollBackAndThrow()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext rollbackCtx = new ExecutionContext(_connectionString, 30, IsolationLevel.ReadCommitted, TransactionMode.RollbackOnly);

                using (ISqlConnectionProvider con1 = new SqlConnectionProvider(rollbackCtx.ConnectionString, _logger))
                using (SingleTransactionManager tm1 = new SingleTransactionManager(con1, rollbackCtx, _logger))
                {
                    tm1.BeginTransaction();
                    await new SqlExecution(rollbackCtx, tm1, $"INSERT INTO {table}(Id) VALUES (1);", null!, CommandType.Text, _logger).Execute();
                    Assert.Throws<InvalidOperationException>(() => tm1.Commit());
                }

                await using (ISqlConnectionProvider con2 = new SqlConnectionProvider(rollbackCtx.ConnectionString, _logger))
                await using (SingleTransactionManager tm2 = new SingleTransactionManager(con2, rollbackCtx, _logger))
                {
                    await tm2.BeginTransactionAsync();
                    await new SqlExecution(rollbackCtx, tm2, $"INSERT INTO {table}(Id) VALUES (2);", null!, CommandType.Text, _logger).Execute();
                    await Assert.ThrowsAsync<InvalidOperationException>(() => tm2.CommitAsync());
                }

                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Empty(persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task RollbackOnly_ExplicitManager_MultipleStatementsAndRollbackAsync_WorksCleanly()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext rollbackCtx = new ExecutionContext(_connectionString, 30, IsolationLevel.ReadCommitted, TransactionMode.RollbackOnly);
                await using (ISqlConnectionProvider con = new SqlConnectionProvider(rollbackCtx.ConnectionString, _logger))
                await using (SingleTransactionManager tm = new SingleTransactionManager(con, rollbackCtx, _logger))
                {
                    await tm.BeginTransactionAsync();
                    await new SqlExecution(rollbackCtx, tm, $"INSERT INTO {table}(Id) VALUES (1);", null!, CommandType.Text, _logger).Execute();
                    await new SqlExecution(rollbackCtx, tm, $"INSERT INTO {table}(Id) VALUES (2);", null!, CommandType.Text, _logger).Execute();

                    int inTxCount = await new SqlExecution(rollbackCtx, tm, $"SELECT COUNT(*) FROM {table};", null!, CommandType.Text, _logger).ExecuteScalar<int>();
                    Assert.Equal(2, inTxCount);

                    await tm.RollbackAsync();
                }

                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Empty(persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        #endregion
    }
}
