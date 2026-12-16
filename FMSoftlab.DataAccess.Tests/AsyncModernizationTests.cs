using Dapper;
using FMSoftlab.DataAccess;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using ExecutionContext = FMSoftlab.DataAccess.ExecutionContext;

namespace FMSoftlab.DataAccess.Tests
{
    public class AsyncModernizationTests
    {
        private readonly string _connectionString = TestConfig.ConnectionString;
        private readonly Microsoft.Extensions.Logging.ILogger _logger = NullLogger.Instance;

        private sealed class SpyTransactionManager : ISingleTransactionManager
        {
            public List<CancellationToken> CapturedTokens { get; } = new List<CancellationToken>();
            public int ExecuteCalls { get; private set; }
            public int DisposeCount { get; private set; }
            public int DisposeAsyncCount { get; private set; }

            public void Commit() { }
            public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
            public void Rollback() { }
            public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
            public IDbTransaction BeginTransaction() => throw new NotSupportedException();
            public Task<IDbTransaction> BeginTransactionAsync(CancellationToken cancellationToken = default) => throw new NotSupportedException();

            public Task Execute(
                bool startsTransaction,
                string sql,
                object? parameters,
                Func<IDbConnection, IDbTransaction?, Task> execute,
                CommandType commandType = CommandType.Text,
                CancellationToken cancellationToken = default)
            {
                ExecuteCalls++;
                CapturedTokens.Add(cancellationToken);
                return Task.CompletedTask;
            }

            public async IAsyncEnumerable<T> ExecuteStream<T>(
                bool startsTransaction,
                string sql,
                object? parameters,
                Func<DbConnection, DbTransaction?, IAsyncEnumerable<T>> execute,
                [EnumeratorCancellation] CancellationToken cancellationToken = default,
                CommandType commandType = CommandType.Text)
            {
                await Task.CompletedTask;
                yield break;
            }

            public ValueTask DisposeAsync()
            {
                DisposeAsyncCount++;
                return ValueTask.CompletedTask;
            }

            public void Dispose()
            {
                DisposeCount++;
            }
        }

        private sealed class CountingLogger : Microsoft.Extensions.Logging.ILogger
        {
            public int LogCount { get; set; }
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
                => LogCount++;
        }

        private sealed class ItemDto
        {
            public int Id { get; set; }
            public string? Name { get; set; }
        }

        private async Task<string> CreateTempDbTableAsync(string columnsDefinition)
        {
            string tableName = $"dbo.AsyncTest_{Guid.NewGuid():N}";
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
            return (await new SqlExecution(ctx, $"SELECT Id FROM {tableName} ORDER BY Id;", null!, CommandType.Text, _logger).Query<int>()).ToList();
        }

        #region Pure Unit Tests (Spy Factory)

        [Fact]
        public async Task SqlExecution_AllNonStreamingMethods_PropagateCancellationTokenAndCallDisposeAsync()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            List<SpyTransactionManager> created = new List<SpyTransactionManager>();
            using CancellationTokenSource cts = new CancellationTokenSource();

            SqlExecution execution = new SqlExecution(
                context,
                () =>
                {
                    SpyTransactionManager tm = new SpyTransactionManager();
                    created.Add(tm);
                    return tm;
                },
                "SELECT 1",
                null!,
                CommandType.Text,
                _logger);

            await execution.Execute(cts.Token);
            await execution.Query<int>(cts.Token);
            await execution.Query(cts.Token);
            await execution.FirstOrDefault<int>(cts.Token);
            await execution.ExecuteScalar<int>(cts.Token);
            await execution.ExecuteScalar(cts.Token);
            await execution.QueryMultiple(_ => Task.CompletedTask, cts.Token);

            Assert.Equal(7, created.Count);
            Assert.All(created, tm =>
            {
                Assert.Equal(1, tm.ExecuteCalls);
                Assert.Equal(cts.Token, Assert.Single(tm.CapturedTokens));
                Assert.Equal(1, tm.DisposeAsyncCount);
                Assert.Equal(0, tm.DisposeCount);
            });
        }

        [Fact]
        public async Task SqlExecution_FirstOrDefault_UsesDirectSingleExecuteWithCancellationToken()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            SpyTransactionManager spy = new SpyTransactionManager();
            using CancellationTokenSource cts = new CancellationTokenSource();

            SqlExecution execution = new SqlExecution(context, () => spy, "SELECT 1", null!, CommandType.Text, _logger);
            int result = await execution.FirstOrDefault<int>(cts.Token);

            Assert.Equal(0, result);
            Assert.Equal(1, spy.ExecuteCalls);
            Assert.Equal(cts.Token, Assert.Single(spy.CapturedTokens));
            Assert.Equal(1, spy.DisposeAsyncCount);
        }

        [Fact]
        public async Task SqlExecution_ExternalManager_AllAsyncMethods_NeverDisposeOrDisposeAsync()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            SpyTransactionManager externalSpy = new SpyTransactionManager();
            using CancellationTokenSource cts = new CancellationTokenSource();

            SqlExecution execution = new SqlExecution(context, externalSpy, "SELECT 1", null!, CommandType.Text, _logger);

            await execution.Execute(cts.Token);
            await execution.Query<int>(cts.Token);
            await execution.Query(cts.Token);
            await execution.FirstOrDefault<int>(cts.Token);
            await execution.ExecuteScalar<int>(cts.Token);
            await execution.ExecuteScalar(cts.Token);
            await execution.QueryMultiple(_ => Task.CompletedTask, cts.Token);

            Assert.Equal(7, externalSpy.ExecuteCalls);
            Assert.All(externalSpy.CapturedTokens, token => Assert.Equal(cts.Token, token));
            Assert.Equal(0, externalSpy.DisposeAsyncCount);
            Assert.Equal(0, externalSpy.DisposeCount);
        }

        #endregion

        #region SqlConnectionProvider Async Disposal

        [Fact]
        public async Task SqlConnectionProvider_DisposeAsync_OwnedConnection_ClosesDisposesAndIsIdempotent()
        {
            SqlConnectionProvider provider = new SqlConnectionProvider(_connectionString, _logger);
            await provider.OpenAsync();
            Assert.Equal(ConnectionState.Open, provider.Connection.State);

            await provider.DisposeAsync();
            await provider.DisposeAsync();

            Assert.Equal(ConnectionState.Closed, provider.Connection.State);
        }

        [Fact]
        public async Task SqlConnectionProvider_DisposeAsync_ExternalConnection_UnsubscribesInfoMessageAndKeepsOpen()
        {
            CountingLogger spyLogger = new CountingLogger();
            await using SqlConnection sqlConnection = new SqlConnection(_connectionString);
            await sqlConnection.OpenAsync();

            await using (SqlConnectionProvider provider = new SqlConnectionProvider(sqlConnection, true, spyLogger))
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

        #endregion

        #region SingleTransactionManager Async Commit/Rollback/Dispose

        [Fact]
        public async Task SingleTransactionManager_CommitAsync_PersistsMultipleStatements()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString);
                await using (ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger))
                await using (SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger))
                {
                    await tm.BeginTransactionAsync();
                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (1);", null!, CommandType.Text, _logger).Execute();
                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (2);", null!, CommandType.Text, _logger).Execute();
                    await tm.CommitAsync();
                }

                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Equal(new[] { 1, 2 }, persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task SingleTransactionManager_RollbackAsync_RevertsChanges()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString);
                await using (ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger))
                await using (SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger))
                {
                    await tm.BeginTransactionAsync();
                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (1);", null!, CommandType.Text, _logger).Execute();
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

        [Fact]
        public async Task SingleTransactionManager_DisposeAsync_WithoutCommit_RollsBackUncommittedChanges()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString);
                await using (ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger))
                await using (SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger))
                {
                    await tm.BeginTransactionAsync();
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

        [Fact]
        public async Task SingleTransactionManager_DisposeAsync_WithCompletedServerTransaction_DoesNotThrow()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            await using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
            SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);
            await tm.BeginTransactionAsync();

            await new SqlExecution(context, tm, "ROLLBACK TRANSACTION;", null!, CommandType.Text, _logger).Execute();

            await tm.DisposeAsync();
        }

        [Fact]
        public async Task SingleTransactionManager_CommitAsyncAndRollbackAsync_WhenNoTransaction_AreNoOps()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            await using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
            await using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);

            await tm.CommitAsync();
            await tm.RollbackAsync();

            await tm.BeginTransactionAsync();
            await new SqlExecution(context, tm, "SELECT 1;", null!, CommandType.Text, _logger).ExecuteScalar<int>();
            await tm.CommitAsync();

            await tm.CommitAsync();
            await tm.RollbackAsync();
        }

        [Fact]
        public async Task SingleTransactionManager_SequentialAsyncTransactions_CommitAsyncThenRollbackAsyncThenCommitAsync()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString);
                await using (ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger))
                await using (SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger))
                {
                    await tm.BeginTransactionAsync();
                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (1);", null!, CommandType.Text, _logger).Execute();
                    await tm.CommitAsync();

                    await tm.BeginTransactionAsync();
                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (2);", null!, CommandType.Text, _logger).Execute();
                    await tm.RollbackAsync();

                    await tm.BeginTransactionAsync();
                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id) VALUES (3);", null!, CommandType.Text, _logger).Execute();
                    await tm.CommitAsync();
                }

                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Equal(new[] { 1, 3 }, persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        #endregion

        #region FirstOrDefault<T> Integration Tests

        [Fact]
        public async Task FirstOrDefault_MultiRowResultSet_ReturnsFirstRow()
        {
            ExecutionContext context = new ExecutionContext(_connectionString) { BeginTransaction = false };
            SqlExecution execution = new SqlExecution(
                context,
                "SELECT v.Id, v.Name FROM (VALUES (10, N'first'), (20, N'second'), (30, N'third')) AS v(Id, Name) ORDER BY v.Id;",
                null!,
                CommandType.Text,
                _logger);

            ItemDto? first = await execution.FirstOrDefault<ItemDto>();

            Assert.NotNull(first);
            Assert.Equal(10, first.Id);
            Assert.Equal("first", first.Name);
        }

        [Fact]
        public async Task FirstOrDefault_EmptyResultSet_ReturnsDefaultForValueAndReferenceTypes()
        {
            ExecutionContext context = new ExecutionContext(_connectionString) { BeginTransaction = false };

            int emptyInt = await new SqlExecution(context, "SELECT 1 WHERE 1 = 0;", null!, CommandType.Text, _logger).FirstOrDefault<int>();
            ItemDto? emptyObj = await new SqlExecution(context, "SELECT 1 AS Id, N'x' AS Name WHERE 1 = 0;", null!, CommandType.Text, _logger).FirstOrDefault<ItemDto>();

            Assert.Equal(0, emptyInt);
            Assert.Null(emptyObj);
        }

        [Fact]
        public async Task FirstOrDefault_WithExternalTransaction_ReadsUncommittedRowAndRespectsRollbackAsync()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY, Name nvarchar(50)");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString);
                await using (ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger))
                await using (SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger))
                {
                    await tm.BeginTransactionAsync();
                    await new SqlExecution(context, tm, $"INSERT INTO {table}(Id, Name) VALUES (7, N'in-tx');", null!, CommandType.Text, _logger).Execute();

                    ItemDto? row = await new SqlExecution(context, tm, $"SELECT Id, Name FROM {table};", null!, CommandType.Text, _logger).FirstOrDefault<ItemDto>();
                    Assert.NotNull(row);
                    Assert.Equal(7, row.Id);
                    Assert.Equal("in-tx", row.Name);

                    await tm.RollbackAsync();
                }

                ItemDto? afterRollback = await new SqlExecution(
                    new ExecutionContext(_connectionString) { BeginTransaction = false },
                    $"SELECT Id, Name FROM {table};",
                    null!,
                    CommandType.Text,
                    _logger).FirstOrDefault<ItemDto>();
                Assert.Null(afterRollback);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        #endregion

        #region CancellationToken Integration Tests

        [Fact]
        public async Task Execute_PreCanceledToken_ThrowsOperationCanceledException()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            using CancellationTokenSource cts = new CancellationTokenSource();
            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                new SqlExecution(context, "SELECT 1;", null!, CommandType.Text, _logger).Execute(cts.Token));
        }

        [Fact]
        public async Task Execute_CanceledDuringLongRunningSql_AbortsQuicklyAndRollsBackOwnedWrite()
        {
            string table = await CreateTempDbTableAsync("Id int PRIMARY KEY");
            try
            {
                ExecutionContext context = new ExecutionContext(_connectionString) { BeginTransaction = true };
                using CancellationTokenSource cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(250));
                Stopwatch sw = Stopwatch.StartNew();

                Exception ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                    new SqlExecution(
                        context,
                        $"INSERT INTO {table}(Id) VALUES (1); WAITFOR DELAY '00:00:10';",
                        null!,
                        CommandType.Text,
                        _logger).Execute(cts.Token));

                sw.Stop();

                Assert.True(ex is OperationCanceledException || ex is SqlException, $"Unexpected exception type: {ex.GetType()}");
                Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5), $"Cancellation took too long: {sw.Elapsed}");

                List<int> persisted = await QueryIdsOnFreshConnectionAsync(table);
                Assert.Empty(persisted);
            }
            finally
            {
                await DropTableIfExistsAsync(table);
            }
        }

        [Fact]
        public async Task Query_PreCanceledToken_ThrowsOperationCanceledException()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            using CancellationTokenSource cts = new CancellationTokenSource();
            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                new SqlExecution(context, "SELECT 1;", null!, CommandType.Text, _logger).Query<int>(cts.Token));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                new SqlExecution(context, "SELECT 1;", null!, CommandType.Text, _logger).Query(cts.Token));
        }

        [Fact]
        public async Task FirstOrDefault_PreCanceledToken_ThrowsOperationCanceledException()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            using CancellationTokenSource cts = new CancellationTokenSource();
            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                new SqlExecution(context, "SELECT 1;", null!, CommandType.Text, _logger).FirstOrDefault<int>(cts.Token));
        }

        [Fact]
        public async Task ExecuteScalar_PreCanceledToken_ThrowsOperationCanceledException()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            using CancellationTokenSource cts = new CancellationTokenSource();
            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                new SqlExecution(context, "SELECT 1;", null!, CommandType.Text, _logger).ExecuteScalar<int>(cts.Token));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                new SqlExecution(context, "SELECT 1;", null!, CommandType.Text, _logger).ExecuteScalar(cts.Token));
        }

        [Fact]
        public async Task QueryMultiple_PreCanceledToken_ThrowsOperationCanceledException()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            using CancellationTokenSource cts = new CancellationTokenSource();
            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                new SqlExecution(context, "SELECT 1; SELECT 2;", null!, CommandType.Text, _logger)
                    .QueryMultiple(_ => Task.CompletedTask, cts.Token));
        }

        [Fact]
        public async Task Query_CanceledDuringLongRunningSql_AbortsQuickly()
        {
            ExecutionContext context = new ExecutionContext(_connectionString) { BeginTransaction = false };
            using CancellationTokenSource cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(250));
            Stopwatch sw = Stopwatch.StartNew();

            Exception ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                new SqlExecution(
                    context,
                    "WAITFOR DELAY '00:00:10'; SELECT 1;",
                    null!,
                    CommandType.Text,
                    _logger).Query<int>(cts.Token));

            sw.Stop();

            Assert.True(ex is OperationCanceledException || ex is SqlException, $"Unexpected exception type: {ex.GetType()}");
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5), $"Cancellation took too long: {sw.Elapsed}");
        }

        #endregion
    }
}
