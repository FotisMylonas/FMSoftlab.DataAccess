using Dapper;
using FMSoftlab.DataAccess;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using ExecutionContext = FMSoftlab.DataAccess.ExecutionContext;

namespace FMSoftlab.DataAccess.Tests
{
    public class SqlExecutionLifecycleTests
    {
        private const int CheckValue = 123456;
        private readonly string _connectionString = TestConfig.ConnectionString;
        private readonly Microsoft.Extensions.Logging.ILogger _logger = NullLogger.Instance;

        private sealed class FakeTransactionManager : ISingleTransactionManager
        {
            public int ExecuteCalls { get; private set; }
            public int ExecuteStreamCalls { get; private set; }
            public int DisposeCount { get; private set; }
            public int DisposeAsyncCount { get; private set; }
            public bool? LastStartsTransaction { get; private set; }
            public string? LastSql { get; private set; }
            public CommandType? LastCommandType { get; private set; }
            public CancellationToken LastCancellationToken { get; private set; }
            public Exception? ExecuteException { get; set; }
            public Exception? StreamException { get; set; }
            public int ThrowStreamExceptionAfterItems { get; set; }
            public object[] StreamItems { get; set; } = Array.Empty<object>();

            public void Commit()
            {
            }

            public Task CommitAsync(CancellationToken cancellationToken = default)
            {
                return Task.CompletedTask;
            }

            public void Rollback()
            {
            }

            public Task RollbackAsync(CancellationToken cancellationToken = default)
            {
                return Task.CompletedTask;
            }

            public IDbTransaction BeginTransaction()
            {
                throw new NotSupportedException();
            }

            public Task<IDbTransaction> BeginTransactionAsync(CancellationToken cancellationToken = default)
            {
                throw new NotSupportedException();
            }

            public Task Execute(
                bool startsTransaction,
                string sql,
                object? parameters,
                Func<IDbConnection, IDbTransaction?, Task> execute,
                CommandType commandType = CommandType.Text,
                CancellationToken cancellationToken = default)
            {
                ExecuteCalls++;
                LastStartsTransaction = startsTransaction;
                LastSql = sql;
                LastCommandType = commandType;
                LastCancellationToken = cancellationToken;

                if (ExecuteException != null)
                {
                    return Task.FromException(ExecuteException);
                }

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
                ExecuteStreamCalls++;
                LastStartsTransaction = startsTransaction;
                LastSql = sql;
                LastCommandType = commandType;
                LastCancellationToken = cancellationToken;

                await Task.Yield();

                int yielded = 0;
                foreach (object item in StreamItems)
                {
                    if (StreamException != null && yielded >= ThrowStreamExceptionAfterItems)
                    {
                        throw StreamException;
                    }

                    yield return (T)item;
                    yielded++;
                }

                if (StreamException != null)
                {
                    throw StreamException;
                }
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

        [Fact]
        public void Constructor_Owned_DoesNotEagerlyCreateTransactionManager()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            int factoryCalls = 0;

            SqlExecution execution = new SqlExecution(
                context,
                () =>
                {
                    factoryCalls++;
                    return new FakeTransactionManager();
                },
                "SELECT 1",
                null!,
                CommandType.Text,
                _logger);

            Assert.NotNull(execution);
            Assert.Equal(0, factoryCalls);
        }

        [Fact]
        public void QueryUnbufferedAsync_NotEnumerated_DoesNotCreateTransactionManager()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            int factoryCalls = 0;

            SqlExecution execution = new SqlExecution(
                context,
                () =>
                {
                    factoryCalls++;
                    return new FakeTransactionManager();
                },
                "SELECT 1",
                null!,
                CommandType.Text,
                _logger);

            IAsyncEnumerable<int> typedStream = execution.QueryUnbufferedAsync<int>();
            IAsyncEnumerable<dynamic> dynamicStream = execution.QueryUnbufferedAsync();

            Assert.NotNull(typedStream);
            Assert.NotNull(dynamicStream);
            Assert.Equal(0, factoryCalls);
        }

        [Fact]
        public async Task Owned_ReusableAcrossAllMethods_CreatesAndDisposesFreshManagerPerCall()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            List<FakeTransactionManager> created = new List<FakeTransactionManager>();

            SqlExecution execution = new SqlExecution(
                context,
                () =>
                {
                    FakeTransactionManager tm = new FakeTransactionManager
                    {
                        StreamItems = new object[] { 42 }
                    };
                    created.Add(tm);
                    return tm;
                },
                "SELECT @Id",
                new { Id = 1 },
                CommandType.Text,
                _logger);

            await execution.Execute();
            await execution.Query<int>();
            await execution.Query();
            await execution.FirstOrDefault<int>();
            await execution.ExecuteScalar<int>();
            await execution.ExecuteScalar();
            await execution.QueryMultiple(_ => Task.CompletedTask);

            IAsyncEnumerable<int> reusableStream = execution.QueryUnbufferedAsync<int>();
            List<int> firstPass = new List<int>();
            await foreach (int item in reusableStream)
            {
                firstPass.Add(item);
            }

            List<int> secondPass = new List<int>();
            await foreach (int item in reusableStream)
            {
                secondPass.Add(item);
            }

            List<dynamic> dynamicPass = new List<dynamic>();
            await foreach (dynamic item in execution.QueryUnbufferedAsync())
            {
                dynamicPass.Add(item);
            }

            Assert.Equal(10, created.Count);
            Assert.Equal(10, created.Distinct().Count());
            Assert.All(created, tm =>
            {
                Assert.Equal(1, tm.DisposeAsyncCount);
                Assert.Equal(0, tm.DisposeCount);
                Assert.True(tm.LastStartsTransaction);
                Assert.Equal(CommandType.Text, tm.LastCommandType);
            });
            Assert.Equal(new[] { 42 }, firstPass);
            Assert.Equal(new[] { 42 }, secondPass);
            Assert.Single(dynamicPass);
        }

        [Fact]
        public async Task Owned_ExceptionInExecute_DisposesManagerAndAllowsSubsequentRetry()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            List<FakeTransactionManager> created = new List<FakeTransactionManager>();

            SqlExecution execution = new SqlExecution(
                context,
                () =>
                {
                    FakeTransactionManager tm = new FakeTransactionManager
                    {
                        ExecuteException = created.Count == 0 ? new InvalidOperationException("transient error") : null
                    };
                    created.Add(tm);
                    return tm;
                },
                "SELECT 1",
                null!,
                CommandType.Text,
                _logger);

            InvalidOperationException ex = await Assert.ThrowsAsync<InvalidOperationException>(() => execution.Execute());
            Assert.Equal("transient error", ex.Message);

            await execution.Execute();

            Assert.Equal(2, created.Count);
            Assert.Equal(1, created[0].DisposeAsyncCount);
            Assert.Equal(0, created[0].DisposeCount);
            Assert.Equal(1, created[1].DisposeAsyncCount);
            Assert.Equal(0, created[1].DisposeCount);
        }

        [Fact]
        public async Task Owned_ExceptionInStream_DisposesManagerAndAllowsSubsequentReEnumeration()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            List<FakeTransactionManager> created = new List<FakeTransactionManager>();

            SqlExecution execution = new SqlExecution(
                context,
                () =>
                {
                    FakeTransactionManager tm = created.Count == 0
                        ? new FakeTransactionManager
                        {
                            StreamItems = new object[] { 1, 2 },
                            ThrowStreamExceptionAfterItems = 1,
                            StreamException = new InvalidOperationException("stream failed")
                        }
                        : new FakeTransactionManager
                        {
                            StreamItems = new object[] { 1, 2 }
                        };
                    created.Add(tm);
                    return tm;
                },
                "SELECT 1",
                null!,
                CommandType.Text,
                _logger);

            IAsyncEnumerable<int> stream = execution.QueryUnbufferedAsync<int>();
            List<int> firstAttempt = new List<int>();

            InvalidOperationException ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                await foreach (int item in stream)
                {
                    firstAttempt.Add(item);
                }
            });

            Assert.Equal("stream failed", ex.Message);
            Assert.Equal(new[] { 1 }, firstAttempt);

            List<int> secondAttempt = new List<int>();
            await foreach (int item in stream)
            {
                secondAttempt.Add(item);
            }

            Assert.Equal(new[] { 1, 2 }, secondAttempt);
            Assert.Equal(2, created.Count);
            Assert.Equal(1, created[0].DisposeAsyncCount);
            Assert.Equal(0, created[0].DisposeCount);
            Assert.Equal(1, created[1].DisposeAsyncCount);
            Assert.Equal(0, created[1].DisposeCount);
        }

        [Fact]
        public async Task ExternalManager_ReusableAcrossCallsAndErrors_NeverDisposed()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            FakeTransactionManager externalTm = new FakeTransactionManager
            {
                StreamItems = new object[] { 7, 8 }
            };

            SqlExecution execution = new SqlExecution(context, externalTm, "SELECT 1", null!, CommandType.Text, _logger);

            await execution.Execute();
            await execution.Query<int>();
            await execution.ExecuteScalar<int>();

            List<int> streamed = new List<int>();
            await foreach (int item in execution.QueryUnbufferedAsync<int>())
            {
                streamed.Add(item);
            }

            externalTm.ExecuteException = new InvalidOperationException("boom");
            await Assert.ThrowsAsync<InvalidOperationException>(() => execution.Execute());

            Assert.Equal(new[] { 7, 8 }, streamed);
            Assert.Equal(4, externalTm.ExecuteCalls);
            Assert.Equal(1, externalTm.ExecuteStreamCalls);
            Assert.Equal(0, externalTm.DisposeCount);
            Assert.Equal(0, externalTm.DisposeAsyncCount);
            Assert.False(externalTm.LastStartsTransaction);
        }

        [Fact]
        public void Constructors_NullRequiredArguments_ThrowArgumentNullException()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            FakeTransactionManager externalTm = new FakeTransactionManager();

            Assert.Throws<ArgumentNullException>(() =>
                new SqlExecution(null!, "SELECT 1", null!, CommandType.Text, _logger));
            Assert.Throws<ArgumentNullException>(() =>
                new SqlExecution(null!, externalTm, "SELECT 1", null!, CommandType.Text, _logger));
            Assert.Throws<ArgumentNullException>(() =>
                new SqlExecution(context, (ISingleTransactionManager)null!, "SELECT 1", null!, CommandType.Text, _logger));
            Assert.Throws<ArgumentNullException>(() =>
                new SqlExecution(context, (Func<ISingleTransactionManager>)null!, "SELECT 1", null!, CommandType.Text, _logger));
        }

        [Fact]
        public async Task Integration_Owned_RepeatedExecutionOnSameInstance_AcrossMethods_Succeeds()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });
            SqlExecution execution = new SqlExecution(context, "SELECT @Id AS Id", dyn, CommandType.Text, _logger);

            int scalar1 = await execution.ExecuteScalar<int>();
            List<int> queryRows = (await execution.Query<int>()).ToList();
            int first = await execution.FirstOrDefault<int>();
            object? scalarObj = await execution.ExecuteScalar();
            await execution.Execute();
            int scalar2 = await execution.ExecuteScalar<int>();

            Assert.Equal(CheckValue, scalar1);
            Assert.Equal(new[] { CheckValue }, queryRows);
            Assert.Equal(CheckValue, first);
            Assert.Equal(CheckValue, Convert.ToInt32(scalarObj));
            Assert.Equal(CheckValue, scalar2);
        }

        [Fact]
        public async Task Integration_Owned_QueryMultiple_RepeatedOnSameInstance_Succeeds()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            SqlExecution execution = new SqlExecution(context, "SELECT 1; SELECT 2;", null!, CommandType.Text, _logger);

            for (int i = 0; i < 3; i++)
            {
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
        }

        [Fact]
        public async Task Integration_Owned_QueryUnbufferedAsync_EnumeratedMultipleTimesAndEarlyBreak_Succeeds()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            SqlExecution execution = new SqlExecution(
                context,
                "SELECT v.Id FROM (VALUES (1), (2), (3)) AS v(Id) ORDER BY v.Id",
                null!,
                CommandType.Text,
                _logger);

            IAsyncEnumerable<int> stream = execution.QueryUnbufferedAsync<int>();

            List<int> earlyBreakRows = new List<int>();
            await foreach (int id in stream)
            {
                earlyBreakRows.Add(id);
                break;
            }

            List<int> fullPass1 = new List<int>();
            await foreach (int id in stream)
            {
                fullPass1.Add(id);
            }

            List<int> fullPass2 = new List<int>();
            await foreach (int id in execution.QueryUnbufferedAsync<int>())
            {
                fullPass2.Add(id);
            }

            Assert.Equal(new[] { 1 }, earlyBreakRows);
            Assert.Equal(new[] { 1, 2, 3 }, fullPass1);
            Assert.Equal(new[] { 1, 2, 3 }, fullPass2);
        }

        [Fact]
        public async Task Integration_Owned_ConcurrentReuseOnSameInstance_Succeeds()
        {
            ExecutionContext context = new ExecutionContext(_connectionString) { BeginTransaction = false };
            DynamicParameters dyn = new DynamicParameters(new { Id = CheckValue });
            SqlExecution execution = new SqlExecution(context, "SELECT @Id AS Id", dyn, CommandType.Text, _logger);

            Task<int>[] scalarTasks = Enumerable.Range(0, 10)
                .Select(_ => execution.ExecuteScalar<int>())
                .ToArray();

            Task<List<int>>[] streamTasks = Enumerable.Range(0, 5)
                .Select(async _ =>
                {
                    List<int> items = new List<int>();
                    await foreach (int item in execution.QueryUnbufferedAsync<int>())
                    {
                        items.Add(item);
                    }
                    return items;
                })
                .ToArray();

            int[] scalarResults = await Task.WhenAll(scalarTasks);
            List<int>[] streamResults = await Task.WhenAll(streamTasks);

            Assert.All(scalarResults, r => Assert.Equal(CheckValue, r));
            Assert.All(streamResults, list => Assert.Equal(new[] { CheckValue }, list));
        }

        [Fact]
        public async Task Integration_Owned_SqlErrorThenRetryOnSameInstance_Recovers()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            DynamicParameters dyn = new DynamicParameters();
            dyn.Add("Divisor", 0);

            SqlExecution execution = new SqlExecution(context, "SELECT 10 / @Divisor", dyn, CommandType.Text, _logger);

            await Assert.ThrowsAsync<SqlException>(() => execution.ExecuteScalar<int>());

            dyn.Add("Divisor", 2);
            int result = await execution.ExecuteScalar<int>();

            Assert.Equal(5, result);
        }

        [Fact]
        public async Task Integration_ExternalManager_RepeatedExecutionInSingleTransaction_Succeeds()
        {
            ExecutionContext context = new ExecutionContext(_connectionString);
            using ISqlConnectionProvider con = new SqlConnectionProvider(context.ConnectionString, _logger);
            using SingleTransactionManager tm = new SingleTransactionManager(con, context, _logger);
            tm.BeginTransaction();

            await new SqlExecution(context, tm, "CREATE TABLE #reuse_test(Id int);", null!, CommandType.Text, _logger).Execute();

            DynamicParameters dyn = new DynamicParameters();
            dyn.Add("Val", 1);
            SqlExecution insertExec = new SqlExecution(
                context,
                tm,
                "INSERT INTO #reuse_test(Id) VALUES (@Val);",
                dyn,
                CommandType.Text,
                _logger);

            await insertExec.Execute();
            dyn.Add("Val", 2);
            await insertExec.Execute();
            dyn.Add("Val", 3);
            await insertExec.Execute();

            int count = await new SqlExecution(context, tm, "SELECT COUNT(*) FROM #reuse_test", null!, CommandType.Text, _logger).ExecuteScalar<int>();
            tm.Rollback();

            Assert.Equal(3, count);
        }
    }
}
