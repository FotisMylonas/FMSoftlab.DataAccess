using Dapper;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using ExecutionContext = FMSoftlab.DataAccess.ExecutionContext;

namespace FMSoftlab.DataAccess.Tests
{
    public class MemoryLeakTests
    {
        private const string DummyConnectionString =
            "Server=127.0.0.1;Database=tempdb;Trusted_Connection=True;TrustServerCertificate=True";

        #region GC Helpers & Reflection Utilities

        private static void ForceFullGc()
        {
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
        }

        private static void AssertCollected(params WeakReference[] references)
        {
            for (int attempt = 0; attempt < 10; attempt++)
            {
                ForceFullGc();
                if (references.All(r => !r.IsAlive))
                    return;
                Thread.Sleep(10);
            }

            int surviving = references.Count(r => r.IsAlive);
            Assert.Fail($"Expected all {references.Length} tracked object(s) to be garbage-collected, but {surviving} remained alive.");
        }

        private static T GetPrivateField<T>(object instance, string fieldName)
        {
            FieldInfo? field = instance.GetType().GetField(fieldName, BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(field);
            object? value = field.GetValue(instance);
            Assert.NotNull(value);
            return (T)value!;
        }

        #endregion

        #region Test Doubles

        private sealed class TrackingLogger : Microsoft.Extensions.Logging.ILogger
        {
            private readonly byte[] _payload = new byte[1024];
            public bool EnableTrace { get; set; }
            public int LogCount { get; private set; }

            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel)
                => EnableTrace || logLevel > LogLevel.Trace;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                LogCount++;
                _ = _payload.Length;
            }
        }

        private sealed class TransactionStats
        {
            public int CreatedCount;
            public int CommitCount;
            public int RollbackCount;
            public int DisposeCount;
            public int DisposeAsyncCount;
        }

        private sealed class FakeDbTransaction : DbTransaction
        {
            private readonly byte[] _payload = new byte[1024];
            private readonly DbConnection? _connection;
            private readonly IsolationLevel _isolationLevel;
            private readonly TransactionStats _stats;

            public Exception? ThrowOnCommit { get; set; }
            public Exception? ThrowOnRollback { get; set; }

            public FakeDbTransaction(DbConnection? connection, IsolationLevel isolationLevel, TransactionStats stats)
            {
                _connection = connection;
                _isolationLevel = isolationLevel;
                _stats = stats;
                _stats.CreatedCount++;
            }

            public override IsolationLevel IsolationLevel => _isolationLevel;
            protected override DbConnection? DbConnection => _connection;

            public override void Commit()
            {
                _ = _payload.Length;
                if (ThrowOnCommit != null)
                    throw ThrowOnCommit;
                _stats.CommitCount++;
            }

            public override Task CommitAsync(CancellationToken cancellationToken = default)
            {
                Commit();
                return Task.CompletedTask;
            }

            public override void Rollback()
            {
                _ = _payload.Length;
                if (ThrowOnRollback != null)
                    throw ThrowOnRollback;
                _stats.RollbackCount++;
            }

            public override Task RollbackAsync(CancellationToken cancellationToken = default)
            {
                Rollback();
                return Task.CompletedTask;
            }

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    _stats.DisposeCount++;
                }
                base.Dispose(disposing);
            }

            public override ValueTask DisposeAsync()
            {
                _stats.DisposeAsyncCount++;
                return ValueTask.CompletedTask;
            }
        }

        private sealed class FakeConnectionProvider : ISqlConnectionProvider
        {
            private readonly SqlConnection _connection = new SqlConnection(DummyConnectionString);
            public TransactionStats TxStats { get; } = new TransactionStats();
            public List<WeakReference> CreatedTransactions { get; } = new List<WeakReference>();
            public Func<IsolationLevel, TransactionStats, DbConnection, FakeDbTransaction>? TransactionFactory { get; set; }

            public int OpenCount { get; private set; }
            public int OpenAsyncCount { get; private set; }
            public int CloseAsyncCount { get; private set; }
            public int DisposeCount { get; private set; }
            public int DisposeAsyncCount { get; private set; }
            public int BeginTransactionCalls { get; private set; }

            public SqlConnection Connection => _connection;

            public IDbTransaction BeginTransaction(IsolationLevel iso)
            {
                BeginTransactionCalls++;
                FakeDbTransaction tx = TransactionFactory != null
                    ? TransactionFactory(iso, TxStats, _connection)
                    : new FakeDbTransaction(_connection, iso, TxStats);
                CreatedTransactions.Add(new WeakReference(tx));
                return tx;
            }

            public Task<IDbTransaction> BeginTransactionAsync(IsolationLevel iso, CancellationToken cancellationToken = default)
            {
                cancellationToken.ThrowIfCancellationRequested();
                return Task.FromResult(BeginTransaction(iso));
            }

            public void Open()
            {
                OpenCount++;
            }

            public Task OpenAsync(CancellationToken cancellationToken = default)
            {
                cancellationToken.ThrowIfCancellationRequested();
                OpenAsyncCount++;
                return Task.CompletedTask;
            }

            public Task CloseAsync()
            {
                CloseAsyncCount++;
                return Task.CompletedTask;
            }

            public void Dispose()
            {
                DisposeCount++;
            }

            public ValueTask DisposeAsync()
            {
                DisposeAsyncCount++;
                return ValueTask.CompletedTask;
            }

            public void DisposeOwnedConnection()
            {
                _connection.Dispose();
            }
        }

        private sealed class ManagerStats
        {
            public int ExecuteCalls;
            public int ExecuteStreamCalls;
            public int DisposeCount;
            public int DisposeAsyncCount;
        }

        private sealed class FakeTransactionManager : ISingleTransactionManager
        {
            private readonly byte[] _payload = new byte[1024];
            private readonly ManagerStats _stats;

            public Exception? ExecuteException { get; set; }
            public Exception? StreamException { get; set; }
            public int ThrowStreamExceptionAfterItems { get; set; }
            public object[] StreamItems { get; set; } = Array.Empty<object>();

            public FakeTransactionManager(ManagerStats? stats = null)
            {
                _stats = stats ?? new ManagerStats();
            }

            public int ExecuteCalls => _stats.ExecuteCalls;
            public int ExecuteStreamCalls => _stats.ExecuteStreamCalls;
            public int DisposeCount => _stats.DisposeCount;
            public int DisposeAsyncCount => _stats.DisposeAsyncCount;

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
                _ = _payload.Length;
                _stats.ExecuteCalls++;
                if (ExecuteException != null)
                    return Task.FromException(ExecuteException);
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
                _ = _payload.Length;
                _stats.ExecuteStreamCalls++;
                await Task.Yield();

                int yielded = 0;
                foreach (object item in StreamItems)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (StreamException != null && yielded >= ThrowStreamExceptionAfterItems)
                        throw StreamException;

                    yield return (T)item;
                    yielded++;
                }

                if (StreamException != null)
                    throw StreamException;
            }

            public void Dispose()
            {
                _stats.DisposeCount++;
            }

            public ValueTask DisposeAsync()
            {
                _stats.DisposeAsyncCount++;
                return ValueTask.CompletedTask;
            }
        }

        private sealed class EnumeratorStats
        {
            public int CreatedCount;
            public int DisposeAsyncCount;
        }

        private sealed class TrackingAsyncEnumerable<T> : IAsyncEnumerable<T>
        {
            private readonly T[] _items;
            private readonly EnumeratorStats _stats;
            private readonly List<WeakReference> _createdRefs;
            private readonly Exception? _throwAfterException;
            private readonly int _throwAfterCount;

            public TrackingAsyncEnumerable(
                T[] items,
                EnumeratorStats stats,
                List<WeakReference> createdRefs,
                Exception? throwAfterException = null,
                int throwAfterCount = 0)
            {
                _items = items;
                _stats = stats;
                _createdRefs = createdRefs;
                _throwAfterException = throwAfterException;
                _throwAfterCount = throwAfterCount;
            }

            public IAsyncEnumerator<T> GetAsyncEnumerator(CancellationToken cancellationToken = default)
            {
                var enumerator = new TrackingAsyncEnumerator<T>(
                    _items,
                    _stats,
                    _throwAfterException,
                    _throwAfterCount,
                    cancellationToken);
                _createdRefs.Add(new WeakReference(enumerator));
                return enumerator;
            }
        }

        private sealed class TrackingAsyncEnumerator<T> : IAsyncEnumerator<T>
        {
            private readonly byte[] _payload = new byte[1024];
            private readonly T[] _items;
            private readonly EnumeratorStats _stats;
            private readonly Exception? _throwAfterException;
            private readonly int _throwAfterCount;
            private readonly CancellationToken _cancellationToken;
            private int _index = -1;

            public TrackingAsyncEnumerator(
                T[] items,
                EnumeratorStats stats,
                Exception? throwAfterException,
                int throwAfterCount,
                CancellationToken cancellationToken)
            {
                _items = items;
                _stats = stats;
                _throwAfterException = throwAfterException;
                _throwAfterCount = throwAfterCount;
                _cancellationToken = cancellationToken;
                _stats.CreatedCount++;
            }

            public T Current => _items[_index];

            public ValueTask<bool> MoveNextAsync()
            {
                _ = _payload.Length;
                _cancellationToken.ThrowIfCancellationRequested();

                int next = _index + 1;
                if (_throwAfterException != null && next >= _throwAfterCount)
                    return ValueTask.FromException<bool>(_throwAfterException);

                if (next < _items.Length)
                {
                    _index = next;
                    return ValueTask.FromResult(true);
                }

                return ValueTask.FromResult(false);
            }

            public ValueTask DisposeAsync()
            {
                _stats.DisposeAsyncCount++;
                return ValueTask.CompletedTask;
            }
        }

        private sealed class PayloadParameter
        {
            public byte[] Blob { get; } = new byte[2048];
        }

        #endregion

        #region 1. SqlConnectionProvider (Owning vs External Connection & InfoMessage)

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference[] CreateAndDisposeExternalProviderSync(SqlConnection externalConnection, bool logServerMessages)
        {
            TrackingLogger logger = new TrackingLogger();
            SqlConnectionProvider provider = new SqlConnectionProvider(externalConnection, logServerMessages, logger);
            WeakReference providerRef = new WeakReference(provider);
            WeakReference loggerRef = new WeakReference(logger);
            provider.Dispose();
            return new[] { providerRef, loggerRef };
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference[] CreateAndDisposeExternalProviderAsync(SqlConnection externalConnection, bool logServerMessages)
        {
            static async Task<WeakReference[]> RunAsync(SqlConnection conn, bool logMsgs)
            {
                TrackingLogger? logger = new TrackingLogger();
                SqlConnectionProvider? provider = new SqlConnectionProvider(conn, logMsgs, logger);
                WeakReference providerRef = new WeakReference(provider);
                WeakReference loggerRef = new WeakReference(logger);

                await provider.DisposeAsync();

                provider = null;
                logger = null;
                return new[] { providerRef, loggerRef };
            }

            return RunAsync(externalConnection, logServerMessages).GetAwaiter().GetResult();
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static (WeakReference ProviderRef, WeakReference LoggerRef) CreateExternalProviderWithoutStrongRef(
            SqlConnection externalConnection,
            bool logServerMessages)
        {
            TrackingLogger logger = new TrackingLogger();
            SqlConnectionProvider provider = new SqlConnectionProvider(externalConnection, logServerMessages, logger);
            return (new WeakReference(provider), new WeakReference(logger));
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void DisposeProviderFromWeakRef(WeakReference providerRef)
        {
            if (providerRef.Target is IDisposable disposable)
            {
                disposable.Dispose();
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference[] CreateAndDisposeOwnedProvider(bool useContextCtor, bool logServerMessages, bool useAsync, bool doubleDispose)
        {
            static async Task<WeakReference[]> RunAsync(bool ctxCtor, bool logMsgs, bool asyncDispose, bool doubleDisp)
            {
                TrackingLogger? logger = new TrackingLogger();
                SqlConnectionProvider? provider = ctxCtor
                    ? new SqlConnectionProvider(
                        new ExecutionContext(DummyConnectionString) { LogServerMessages = logMsgs },
                        logger)
                    : new SqlConnectionProvider(DummyConnectionString, logger);

                SqlConnection? ownedConn = provider.Connection;
                WeakReference providerRef = new WeakReference(provider);
                WeakReference connRef = new WeakReference(ownedConn);
                WeakReference loggerRef = new WeakReference(logger);

                if (asyncDispose)
                {
                    await provider.DisposeAsync();
                    if (doubleDisp)
                        await provider.DisposeAsync();
                }
                else
                {
                    provider.Dispose();
                    if (doubleDisp)
                        provider.Dispose();
                }

                Assert.True(GetPrivateField<bool>(provider, "_disposed"));

                ownedConn = null;
                provider = null;
                logger = null;
                return new[] { providerRef, connRef, loggerRef };
            }

            return RunAsync(useContextCtor, logServerMessages, useAsync, doubleDispose).GetAwaiter().GetResult();
        }

        [Fact]
        public void SqlConnectionProvider_ExternalConnection_LogServerMessagesTrue_Dispose_ReleasesProviderAndLogger()
        {
            using SqlConnection externalConn = new SqlConnection(DummyConnectionString);

            WeakReference[] refs = CreateAndDisposeExternalProviderSync(externalConn, logServerMessages: true);
            AssertCollected(refs);

            Assert.Equal(DummyConnectionString, externalConn.ConnectionString);
            Assert.Equal(ConnectionState.Closed, externalConn.State);
            GC.KeepAlive(externalConn);
        }

        [Fact]
        public void SqlConnectionProvider_ExternalConnection_LogServerMessagesTrue_DisposeAsync_ReleasesProviderAndLogger()
        {
            using SqlConnection externalConn = new SqlConnection(DummyConnectionString);

            WeakReference[] refs = CreateAndDisposeExternalProviderAsync(externalConn, logServerMessages: true);
            AssertCollected(refs);

            Assert.Equal(DummyConnectionString, externalConn.ConnectionString);
            Assert.Equal(ConnectionState.Closed, externalConn.State);
            GC.KeepAlive(externalConn);
        }

        [Fact]
        public void SqlConnectionProvider_ExternalConnection_LogServerMessagesTrue_RepeatedCreateAndDispose_ReleasesAllProvidersAndLoggers()
        {
            using SqlConnection externalConn = new SqlConnection(DummyConnectionString);
            List<WeakReference> allRefs = new List<WeakReference>(100);

            for (int i = 0; i < 50; i++)
            {
                WeakReference[] batch = (i % 2 == 0)
                    ? CreateAndDisposeExternalProviderSync(externalConn, logServerMessages: true)
                    : CreateAndDisposeExternalProviderAsync(externalConn, logServerMessages: true);
                allRefs.AddRange(batch);
            }

            AssertCollected(allRefs.ToArray());
            Assert.Equal(DummyConnectionString, externalConn.ConnectionString);
            GC.KeepAlive(externalConn);
        }

        [Fact]
        public void SqlConnectionProvider_ExternalConnection_LogServerMessagesTrue_NotDisposed_PositiveControl_RootedUntilDisposed()
        {
            using SqlConnection externalConn = new SqlConnection(DummyConnectionString);

            var (providerRef, loggerRef) = CreateExternalProviderWithoutStrongRef(externalConn, logServerMessages: true);

            ForceFullGc();
            Assert.True(providerRef.IsAlive, "Positive control: undisposed SqlConnectionProvider should stay rooted by InfoMessage.");
            Assert.True(loggerRef.IsAlive, "Positive control: logger on undisposed SqlConnectionProvider should stay rooted.");

            DisposeProviderFromWeakRef(providerRef);

            AssertCollected(providerRef, loggerRef);
            Assert.Equal(DummyConnectionString, externalConn.ConnectionString);
            GC.KeepAlive(externalConn);
        }

        [Fact]
        public void SqlConnectionProvider_ExternalConnection_LogServerMessagesFalse_ReleasesProviderAndLogger()
        {
            using SqlConnection externalConn = new SqlConnection(DummyConnectionString);

            WeakReference[] syncRefs = CreateAndDisposeExternalProviderSync(externalConn, logServerMessages: false);
            WeakReference[] asyncRefs = CreateAndDisposeExternalProviderAsync(externalConn, logServerMessages: false);

            var (undisposedProviderRef, undisposedLoggerRef) = CreateExternalProviderWithoutStrongRef(externalConn, logServerMessages: false);

            AssertCollected(syncRefs.Concat(asyncRefs).Concat(new[] { undisposedProviderRef, undisposedLoggerRef }).ToArray());
            Assert.Equal(DummyConnectionString, externalConn.ConnectionString);
            GC.KeepAlive(externalConn);
        }

        [Fact]
        public void SqlConnectionProvider_OwnedConnection_DisposeAndDisposeAsync_ReleasesProviderConnectionAndLogger()
        {
            WeakReference[] cases =
                CreateAndDisposeOwnedProvider(useContextCtor: true, logServerMessages: true, useAsync: false, doubleDispose: false)
                .Concat(CreateAndDisposeOwnedProvider(useContextCtor: true, logServerMessages: true, useAsync: true, doubleDispose: true))
                .Concat(CreateAndDisposeOwnedProvider(useContextCtor: true, logServerMessages: false, useAsync: false, doubleDispose: true))
                .Concat(CreateAndDisposeOwnedProvider(useContextCtor: false, logServerMessages: false, useAsync: true, doubleDispose: false))
                .ToArray();

            AssertCollected(cases);
        }

        #endregion

        #region 2. SingleTransactionManager (Owning vs External Connection & Transaction Lifecycle)

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference[] CreateAndDisposeOwnedTransactionManager(bool logServerMessages, bool useAsync)
        {
            static async Task<WeakReference[]> RunAsync(bool logMsgs, bool asyncDispose)
            {
                TrackingLogger? logger = new TrackingLogger();
                ExecutionContext ctx = new ExecutionContext(DummyConnectionString)
                {
                    LogServerMessages = logMsgs
                };

                SingleTransactionManager? tm = new SingleTransactionManager(ctx, logger);
                ISqlConnectionProvider? internalProvider = GetPrivateField<ISqlConnectionProvider>(tm, "_connectionProvider");
                SqlConnection? ownedConn = internalProvider.Connection;

                WeakReference tmRef = new WeakReference(tm);
                WeakReference providerRef = new WeakReference(internalProvider);
                WeakReference connRef = new WeakReference(ownedConn);
                WeakReference loggerRef = new WeakReference(logger);

                if (asyncDispose)
                    await tm.DisposeAsync();
                else
                    tm.Dispose();

                Assert.True(GetPrivateField<bool>(internalProvider, "_disposed"));

                ownedConn = null;
                internalProvider = null;
                tm = null;
                logger = null;
                return new[] { tmRef, providerRef, connRef, loggerRef };
            }

            return RunAsync(logServerMessages, useAsync).GetAwaiter().GetResult();
        }

        [Fact]
        public void SingleTransactionManager_OwnsConnection_DisposeAndDisposeAsync_DisposesAndReleasesEntireChain()
        {
            WeakReference[] refs =
                CreateAndDisposeOwnedTransactionManager(logServerMessages: true, useAsync: false)
                .Concat(CreateAndDisposeOwnedTransactionManager(logServerMessages: true, useAsync: true))
                .Concat(CreateAndDisposeOwnedTransactionManager(logServerMessages: false, useAsync: false))
                .Concat(CreateAndDisposeOwnedTransactionManager(logServerMessages: false, useAsync: true))
                .ToArray();

            AssertCollected(refs);
        }

        private enum ManagerOutcome
        {
            CommitSync,
            CommitAsync,
            RollbackSync,
            RollbackAsync,
            UncommittedDisposeSync,
            UncommittedDisposeAsync
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference[] RunExternalProviderTransactionManagerCase(
            FakeConnectionProvider provider,
            ManagerOutcome outcome)
        {
            static async Task<WeakReference[]> RunAsync(FakeConnectionProvider prov, ManagerOutcome mode)
            {
                TrackingLogger? logger = new TrackingLogger();
                ExecutionContext ctx = new ExecutionContext(DummyConnectionString);
                SingleTransactionManager? tm = new SingleTransactionManager(prov, ctx, logger);
                IDbTransaction? tx = mode is ManagerOutcome.CommitAsync or ManagerOutcome.RollbackAsync or ManagerOutcome.UncommittedDisposeAsync
                    ? await tm.BeginTransactionAsync()
                    : tm.BeginTransaction();

                WeakReference tmRef = new WeakReference(tm);
                WeakReference txRef = new WeakReference(tx);
                WeakReference loggerRef = new WeakReference(logger);
                tx = null;

                switch (mode)
                {
                    case ManagerOutcome.CommitSync:
                        tm.Commit();
                        tm.Dispose();
                        break;
                    case ManagerOutcome.CommitAsync:
                        await tm.CommitAsync();
                        await tm.DisposeAsync();
                        break;
                    case ManagerOutcome.RollbackSync:
                        tm.Rollback();
                        tm.Dispose();
                        break;
                    case ManagerOutcome.RollbackAsync:
                        await tm.RollbackAsync();
                        await tm.DisposeAsync();
                        break;
                    case ManagerOutcome.UncommittedDisposeSync:
                        tm.Dispose();
                        break;
                    case ManagerOutcome.UncommittedDisposeAsync:
                        await tm.DisposeAsync();
                        break;
                }

                tm = null;
                logger = null;
                return new[] { tmRef, txRef, loggerRef };
            }

            return RunAsync(provider, outcome).GetAwaiter().GetResult();
        }

        [Fact]
        public void SingleTransactionManager_ExternalConnectionProvider_DisposeAndDisposeAsync_NeverDisposesProviderAndReleasesManagersAndTransactions()
        {
            FakeConnectionProvider provider = new FakeConnectionProvider();
            try
            {
                List<WeakReference> refs = new List<WeakReference>();
                foreach (ManagerOutcome outcome in Enum.GetValues<ManagerOutcome>())
                {
                    refs.AddRange(RunExternalProviderTransactionManagerCase(provider, outcome));
                }

                Assert.Equal(0, provider.DisposeCount);
                Assert.Equal(0, provider.DisposeAsyncCount);
                Assert.Equal(6, provider.TxStats.CreatedCount);
                Assert.Equal(6, provider.TxStats.DisposeCount + provider.TxStats.DisposeAsyncCount);

                AssertCollected(refs.ToArray());
                GC.KeepAlive(provider);
            }
            finally
            {
                provider.DisposeOwnedConnection();
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void RunSequentialTransactionsOnLongLivedManager(SingleTransactionManager tm)
        {
            static async Task RunAsync(SingleTransactionManager manager)
            {
                for (int i = 0; i < 10; i++)
                {
                    switch (i % 4)
                    {
                        case 0:
                            manager.BeginTransaction();
                            manager.Commit();
                            break;
                        case 1:
                            await manager.BeginTransactionAsync();
                            await manager.CommitAsync();
                            break;
                        case 2:
                            manager.BeginTransaction();
                            manager.Rollback();
                            break;
                        case 3:
                            await manager.BeginTransactionAsync();
                            await manager.RollbackAsync();
                            break;
                    }
                }
            }

            RunAsync(tm).GetAwaiter().GetResult();
        }

        [Fact]
        public void SingleTransactionManager_LongLivedManager_SequentialTransactions_ReleasesCompletedTransactions()
        {
            FakeConnectionProvider provider = new FakeConnectionProvider();
            TrackingLogger logger = new TrackingLogger();
            ExecutionContext ctx = new ExecutionContext(DummyConnectionString);
            using SingleTransactionManager tm = new SingleTransactionManager(provider, ctx, logger);

            try
            {
                RunSequentialTransactionsOnLongLivedManager(tm);

                Assert.Equal(10, provider.TxStats.CreatedCount);
                Assert.Equal(10, provider.TxStats.DisposeCount + provider.TxStats.DisposeAsyncCount);
                AssertCollected(provider.CreatedTransactions.ToArray());
                GC.KeepAlive(tm);
                GC.KeepAlive(provider);
            }
            finally
            {
                provider.DisposeOwnedConnection();
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void RunThrowingCommitAndRollbackCycles(FakeConnectionProvider provider, SingleTransactionManager tm)
        {
            static async Task RunAsync(FakeConnectionProvider prov, SingleTransactionManager manager)
            {
                prov.TransactionFactory = (iso, stats, conn) =>
                    new FakeDbTransaction(conn, iso, stats) { ThrowOnCommit = new InvalidOperationException("commit failed") };
                manager.BeginTransaction();
                Assert.Throws<InvalidOperationException>(() => manager.Commit());

                await manager.BeginTransactionAsync();
                await Assert.ThrowsAsync<InvalidOperationException>(() => manager.CommitAsync());

                prov.TransactionFactory = (iso, stats, conn) =>
                    new FakeDbTransaction(conn, iso, stats) { ThrowOnRollback = new InvalidOperationException("rollback failed") };
                manager.BeginTransaction();
                Assert.Throws<InvalidOperationException>(() => manager.Rollback());

                await manager.BeginTransactionAsync();
                await Assert.ThrowsAsync<InvalidOperationException>(() => manager.RollbackAsync());

                prov.TransactionFactory = null;
            }

            RunAsync(provider, tm).GetAwaiter().GetResult();
        }

        [Fact]
        public void SingleTransactionManager_CommitOrRollbackThrows_StillDisposesAndReleasesTransaction()
        {
            FakeConnectionProvider provider = new FakeConnectionProvider();
            TrackingLogger logger = new TrackingLogger();
            ExecutionContext ctx = new ExecutionContext(DummyConnectionString);
            using SingleTransactionManager tm = new SingleTransactionManager(provider, ctx, logger);

            try
            {
                RunThrowingCommitAndRollbackCycles(provider, tm);

                Assert.Equal(4, provider.TxStats.CreatedCount);
                Assert.Equal(4, provider.TxStats.DisposeCount + provider.TxStats.DisposeAsyncCount);
                AssertCollected(provider.CreatedTransactions.ToArray());
                GC.KeepAlive(tm);
                GC.KeepAlive(provider);
            }
            finally
            {
                provider.DisposeOwnedConnection();
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void RunRollbackOnlyExplicitCommitCycles(SingleTransactionManager tm)
        {
            static async Task RunAsync(SingleTransactionManager manager)
            {
                manager.BeginTransaction();
                Assert.Throws<InvalidOperationException>(() => manager.Commit());

                await manager.BeginTransactionAsync();
                await Assert.ThrowsAsync<InvalidOperationException>(() => manager.CommitAsync());
            }

            RunAsync(tm).GetAwaiter().GetResult();
        }

        [Fact]
        public void SingleTransactionManager_RollbackOnly_ExplicitCommitThrows_RollsBackDisposesAndReleasesTransaction()
        {
            FakeConnectionProvider provider = new FakeConnectionProvider();
            TrackingLogger logger = new TrackingLogger();
            ExecutionContext ctx = new ExecutionContext(DummyConnectionString, 30, IsolationLevel.ReadCommitted, TransactionMode.RollbackOnly);
            using SingleTransactionManager tm = new SingleTransactionManager(provider, ctx, logger);

            try
            {
                RunRollbackOnlyExplicitCommitCycles(tm);

                Assert.Equal(2, provider.TxStats.CreatedCount);
                Assert.Equal(2, provider.TxStats.RollbackCount);
                Assert.Equal(2, provider.TxStats.DisposeCount + provider.TxStats.DisposeAsyncCount);
                AssertCollected(provider.CreatedTransactions.ToArray());
                GC.KeepAlive(tm);
                GC.KeepAlive(provider);
            }
            finally
            {
                provider.DisposeOwnedConnection();
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void RunExecutePathsOnManager(
            FakeConnectionProvider provider,
            ExecutionContext ctx,
            SingleTransactionManager tm)
        {
            static async Task RunAsync(ExecutionContext context, SingleTransactionManager manager)
            {
                context.TransactionMode = TransactionMode.Commit;
                await manager.Execute(true, "SELECT 1", null, (_, _) => Task.CompletedTask);
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    manager.Execute(true, "SELECT 1", null, (_, _) => Task.FromException(new InvalidOperationException("fail"))));
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    manager.Execute(true, "SELECT 1", null, (_, _) => Task.FromCanceled(new CancellationToken(true))));

                context.TransactionMode = TransactionMode.RollbackOnly;
                await manager.Execute(true, "SELECT 1", null, (_, _) => Task.CompletedTask);
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    manager.Execute(true, "SELECT 1", null, (_, _) => Task.FromException(new InvalidOperationException("fail-ro"))));

                context.TransactionMode = TransactionMode.None;
                await manager.Execute(true, "SELECT 1", null, (_, _) => Task.CompletedTask);

                context.TransactionMode = TransactionMode.Commit;
            }

            RunAsync(ctx, tm).GetAwaiter().GetResult();
            Assert.Equal(5, provider.TxStats.CreatedCount);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference StartAndUseExternalTransactionInExecute(SingleTransactionManager tm)
        {
            static async Task<WeakReference> RunAsync(SingleTransactionManager manager)
            {
                IDbTransaction? extTx = await manager.BeginTransactionAsync();
                WeakReference extTxRef = new WeakReference(extTx);
                extTx = null;

                await manager.Execute(false, "SELECT 1", null, (_, _) => Task.CompletedTask);
                return extTxRef;
            }

            return RunAsync(tm).GetAwaiter().GetResult();
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void RollbackExternalTransaction(SingleTransactionManager tm)
        {
            tm.RollbackAsync().GetAwaiter().GetResult();
        }

        [Fact]
        public void SingleTransactionManager_Execute_AllTransactionModesAndFailurePaths_ReleasesOwnedTransactions()
        {
            FakeConnectionProvider provider = new FakeConnectionProvider();
            TrackingLogger logger = new TrackingLogger();
            ExecutionContext ctx = new ExecutionContext(DummyConnectionString);
            using SingleTransactionManager tm = new SingleTransactionManager(provider, ctx, logger);

            try
            {
                RunExecutePathsOnManager(provider, ctx, tm);

                Assert.Equal(5, provider.TxStats.DisposeAsyncCount);
                AssertCollected(provider.CreatedTransactions.ToArray());

                WeakReference extTxRef = StartAndUseExternalTransactionInExecute(tm);
                ForceFullGc();
                Assert.True(extTxRef.IsAlive, "Active external transaction should remain rooted by SingleTransactionManager until committed/rolled back.");

                RollbackExternalTransaction(tm);
                AssertCollected(extTxRef);

                GC.KeepAlive(tm);
                GC.KeepAlive(provider);
            }
            finally
            {
                provider.DisposeOwnedConnection();
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference[] RunExecuteStreamPathsOnManager(
            ExecutionContext ctx,
            SingleTransactionManager tm,
            EnumeratorStats enumStats)
        {
            static async Task<WeakReference[]> RunAsync(
                ExecutionContext context,
                SingleTransactionManager manager,
                EnumeratorStats stats)
            {
                List<WeakReference> enumRefs = new List<WeakReference>();

                // 1. Full enumeration (Commit)
                context.TransactionMode = TransactionMode.Commit;
                await foreach (int _ in manager.ExecuteStream(true, "SELECT 1", null,
                    (_, _) => new TrackingAsyncEnumerable<int>(new[] { 1, 2, 3 }, stats, enumRefs)))
                {
                }

                // 2. Full enumeration (RollbackOnly)
                context.TransactionMode = TransactionMode.RollbackOnly;
                await foreach (int _ in manager.ExecuteStream(true, "SELECT 1", null,
                    (_, _) => new TrackingAsyncEnumerable<int>(new[] { 1, 2 }, stats, enumRefs)))
                {
                }

                // 3. Full enumeration (None)
                context.TransactionMode = TransactionMode.None;
                await foreach (int _ in manager.ExecuteStream(true, "SELECT 1", null,
                    (_, _) => new TrackingAsyncEnumerable<int>(new[] { 1 }, stats, enumRefs)))
                {
                }

                // 4. Early break (Commit -> rolls back)
                context.TransactionMode = TransactionMode.Commit;
                await foreach (int _ in manager.ExecuteStream(true, "SELECT 1", null,
                    (_, _) => new TrackingAsyncEnumerable<int>(new[] { 1, 2, 3 }, stats, enumRefs)))
                {
                    break;
                }

                // 5. Mid-stream exception
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                {
                    await foreach (int _ in manager.ExecuteStream(true, "SELECT 1", null,
                        (_, _) => new TrackingAsyncEnumerable<int>(
                            new[] { 1, 2, 3 },
                            stats,
                            enumRefs,
                            new InvalidOperationException("stream error"),
                            throwAfterCount: 1)))
                    {
                    }
                });

                // 6. Cancellation mid-stream
                using CancellationTokenSource cts = new CancellationTokenSource();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                {
                    await foreach (int _ in manager.ExecuteStream(true, "SELECT 1", null,
                        (_, _) => new TrackingAsyncEnumerable<int>(new[] { 1, 2, 3 }, stats, enumRefs),
                        cts.Token))
                    {
                        cts.Cancel();
                    }
                });

                return enumRefs.ToArray();
            }

            return RunAsync(ctx, tm, enumStats).GetAwaiter().GetResult();
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static (WeakReference ExtTxRef, WeakReference EnumRef) RunExecuteStreamWithExternalTransaction(
            SingleTransactionManager tm,
            EnumeratorStats enumStats)
        {
            static async Task<(WeakReference, WeakReference)> RunAsync(SingleTransactionManager manager, EnumeratorStats stats)
            {
                IDbTransaction? extTx = await manager.BeginTransactionAsync();
                WeakReference extTxRef = new WeakReference(extTx);
                extTx = null;

                List<WeakReference> enumRefs = new List<WeakReference>();
                await foreach (int _ in manager.ExecuteStream(false, "SELECT 1", null,
                    (_, _) => new TrackingAsyncEnumerable<int>(new[] { 10, 20 }, stats, enumRefs)))
                {
                }

                return (extTxRef, Assert.Single(enumRefs));
            }

            return RunAsync(tm, enumStats).GetAwaiter().GetResult();
        }

        [Fact]
        public void SingleTransactionManager_ExecuteStream_CompletionEarlyBreakErrorCancellationAndExternalTx_ReleasesEnumeratorsAndTransactions()
        {
            FakeConnectionProvider provider = new FakeConnectionProvider();
            TrackingLogger logger = new TrackingLogger();
            ExecutionContext ctx = new ExecutionContext(DummyConnectionString);
            using SingleTransactionManager tm = new SingleTransactionManager(provider, ctx, logger);
            EnumeratorStats enumStats = new EnumeratorStats();

            try
            {
                WeakReference[] ownedEnumRefs = RunExecuteStreamPathsOnManager(ctx, tm, enumStats);

                Assert.Equal(6, enumStats.CreatedCount);
                Assert.Equal(6, enumStats.DisposeAsyncCount);
                Assert.Equal(5, provider.TxStats.CreatedCount);
                Assert.Equal(5, provider.TxStats.DisposeAsyncCount);

                AssertCollected(ownedEnumRefs.Concat(provider.CreatedTransactions).ToArray());

                var (extTxRef, extEnumRef) = RunExecuteStreamWithExternalTransaction(tm, enumStats);
                Assert.Equal(7, enumStats.CreatedCount);
                Assert.Equal(7, enumStats.DisposeAsyncCount);

                AssertCollected(extEnumRef);
                Assert.True(extTxRef.IsAlive, "External transaction should remain alive until rolled back or committed.");

                RollbackExternalTransaction(tm);
                AssertCollected(extTxRef);

                GC.KeepAlive(tm);
                GC.KeepAlive(provider);
            }
            finally
            {
                provider.DisposeOwnedConnection();
            }
        }

        #endregion

        #region 3. SqlExecution (Owning vs External Transaction Manager)

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference[] ExecuteAllMethodsOnOwnedSqlExecution(
            SqlExecution execution,
            List<WeakReference> createdManagerRefs,
            ManagerStats stats)
        {
            static async Task RunAsync(SqlExecution exec)
            {
                await exec.Execute();
                await exec.Query<int>();
                await exec.Query();
                await exec.FirstOrDefault<int>();
                await exec.ExecuteScalar<int>();
                await exec.ExecuteScalar();
                await exec.QueryMultiple(_ => Task.CompletedTask);

                IAsyncEnumerable<int> stream = exec.QueryUnbufferedAsync<int>();
                await foreach (int _ in stream) { }
                await foreach (int _ in stream) { }

                await foreach (dynamic _ in exec.QueryUnbufferedAsync()) { }
            }

            RunAsync(execution).GetAwaiter().GetResult();
            Assert.Equal(10, createdManagerRefs.Count);
            Assert.Equal(10, stats.DisposeAsyncCount);
            Assert.Equal(0, stats.DisposeCount);
            return createdManagerRefs.ToArray();
        }

        [Fact]
        public void SqlExecution_OwnsTransaction_LongLivedInstanceReusedAcrossAllMethods_ReleasesPerCallManagers()
        {
            ExecutionContext ctx = new ExecutionContext(DummyConnectionString);
            TrackingLogger logger = new TrackingLogger();
            ManagerStats stats = new ManagerStats();
            List<WeakReference> createdManagerRefs = new List<WeakReference>();

            SqlExecution execution = new SqlExecution(
                ctx,
                () =>
                {
                    FakeTransactionManager tm = new FakeTransactionManager(stats)
                    {
                        StreamItems = new object[] { 42 }
                    };
                    createdManagerRefs.Add(new WeakReference(tm));
                    return tm;
                },
                "SELECT 1",
                null,
                CommandType.Text,
                logger);

            WeakReference[] refs = ExecuteAllMethodsOnOwnedSqlExecution(execution, createdManagerRefs, stats);
            AssertCollected(refs);
            GC.KeepAlive(execution);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference[] ExecuteFailureAndCancellationPathsOnOwnedSqlExecution(
            ExecutionContext ctx,
            TrackingLogger logger,
            out SqlExecution execution)
        {
            ManagerStats stats = new ManagerStats();
            List<WeakReference> createdManagerRefs = new List<WeakReference>();
            int callIndex = 0;

            execution = new SqlExecution(
                ctx,
                () =>
                {
                    int idx = callIndex++;
                    FakeTransactionManager tm = idx switch
                    {
                        <= 3 => new FakeTransactionManager(stats)
                        {
                            ExecuteException = new InvalidOperationException("exec error")
                        },
                        4 => new FakeTransactionManager(stats)
                        {
                            StreamItems = new object[] { 1, 2, 3 },
                            ThrowStreamExceptionAfterItems = 1,
                            StreamException = new InvalidOperationException("stream error")
                        },
                        _ => new FakeTransactionManager(stats)
                        {
                            StreamItems = new object[] { 1, 2, 3 }
                        }
                    };
                    createdManagerRefs.Add(new WeakReference(tm));
                    return tm;
                },
                "SELECT 1",
                null,
                CommandType.Text,
                logger);

            static async Task RunAsync(SqlExecution exec)
            {
                await Assert.ThrowsAsync<InvalidOperationException>(() => exec.Execute());
                await Assert.ThrowsAsync<InvalidOperationException>(() => exec.Query<int>());
                await Assert.ThrowsAsync<InvalidOperationException>(() => exec.ExecuteScalar<int>());
                await Assert.ThrowsAsync<InvalidOperationException>(() => exec.QueryMultiple(_ => Task.CompletedTask));

                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                {
                    await foreach (int _ in exec.QueryUnbufferedAsync<int>()) { }
                });

                using CancellationTokenSource cts = new CancellationTokenSource();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                {
                    await foreach (int _ in exec.QueryUnbufferedAsync<int>(cts.Token))
                    {
                        cts.Cancel();
                    }
                });

                await foreach (int _ in exec.QueryUnbufferedAsync<int>())
                {
                    break;
                }
            }

            RunAsync(execution).GetAwaiter().GetResult();
            Assert.Equal(7, createdManagerRefs.Count);
            Assert.Equal(7, stats.DisposeAsyncCount);
            return createdManagerRefs.ToArray();
        }

        [Fact]
        public void SqlExecution_OwnsTransaction_ExceptionsCancellationAndEarlyStreamBreak_ReleasesPerCallManagers()
        {
            ExecutionContext ctx = new ExecutionContext(DummyConnectionString);
            TrackingLogger logger = new TrackingLogger();

            WeakReference[] managerRefs = ExecuteFailureAndCancellationPathsOnOwnedSqlExecution(ctx, logger, out SqlExecution execution);
            AssertCollected(managerRefs);
            GC.KeepAlive(execution);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference[] CreateUnusedSqlExecutionAndStreams(ref int factoryCalls)
        {
            ExecutionContext ctx = new ExecutionContext(DummyConnectionString);
            TrackingLogger logger = new TrackingLogger();
            int localCalls = 0;

            SqlExecution execution = new SqlExecution(
                ctx,
                () =>
                {
                    localCalls++;
                    return new FakeTransactionManager();
                },
                "SELECT 1",
                new PayloadParameter(),
                CommandType.Text,
                logger);

            IAsyncEnumerable<int> typedStream = execution.QueryUnbufferedAsync<int>();
            IAsyncEnumerable<dynamic> dynamicStream = execution.QueryUnbufferedAsync();

            factoryCalls = localCalls;
            return new[]
            {
                new WeakReference(execution),
                new WeakReference(typedStream),
                new WeakReference(dynamicStream),
                new WeakReference(logger)
            };
        }

        [Fact]
        public void SqlExecution_OwnsTransaction_UnusedAndUnenumeratedStream_CreatesNoManagersAndIsCollectable()
        {
            int factoryCalls = -1;
            WeakReference[] refs = CreateUnusedSqlExecutionAndStreams(ref factoryCalls);

            Assert.Equal(0, factoryCalls);
            AssertCollected(refs);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference[] RunShortLivedExternalSqlExecutions(
            ExecutionContext ctx,
            FakeTransactionManager externalTm,
            TrackingLogger logger)
        {
            static async Task<WeakReference[]> RunAsync(
                ExecutionContext context,
                FakeTransactionManager tm,
                TrackingLogger log)
            {
                List<WeakReference> refs = new List<WeakReference>();

                for (int i = 0; i < 20; i++)
                {
                    PayloadParameter? payload = new PayloadParameter();
                    SqlExecution? exec = new SqlExecution(context, tm, "SELECT 1", payload, CommandType.Text, log);

                    refs.Add(new WeakReference(payload));
                    refs.Add(new WeakReference(exec));

                    switch (i % 4)
                    {
                        case 0:
                            await exec.Execute();
                            break;
                        case 1:
                            await exec.Query<int>();
                            break;
                        case 2:
                            await foreach (int _ in exec.QueryUnbufferedAsync<int>()) { }
                            break;
                        case 3:
                            await foreach (int _ in exec.QueryUnbufferedAsync<int>())
                            {
                                break;
                            }
                            break;
                    }

                    payload = null;
                    exec = null;
                }

                tm.ExecuteException = new InvalidOperationException("external failure");
                SqlExecution? failingExec = new SqlExecution(context, tm, "SELECT 1", new PayloadParameter(), CommandType.Text, log);
                refs.Add(new WeakReference(failingExec));
                await Assert.ThrowsAsync<InvalidOperationException>(() => failingExec.Execute());
                tm.ExecuteException = null;
                failingExec = null;

                return refs.ToArray();
            }

            return RunAsync(ctx, externalTm, logger).GetAwaiter().GetResult();
        }

        [Fact]
        public void SqlExecution_ExternalTransactionManager_ShortLivedExecutions_NeverDisposesManagerAndReleasesExecutionsAndParameters()
        {
            ExecutionContext ctx = new ExecutionContext(DummyConnectionString);
            TrackingLogger logger = new TrackingLogger();
            FakeTransactionManager externalTm = new FakeTransactionManager
            {
                StreamItems = new object[] { 1, 2 }
            };

            WeakReference[] refs = RunShortLivedExternalSqlExecutions(ctx, externalTm, logger);

            Assert.Equal(0, externalTm.DisposeCount);
            Assert.Equal(0, externalTm.DisposeAsyncCount);
            Assert.Equal(11, externalTm.ExecuteCalls);
            Assert.Equal(10, externalTm.ExecuteStreamCalls);

            AssertCollected(refs);
            GC.KeepAlive(externalTm);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference[] RunRealExternalOwnershipChain(SqlConnection externalConnection)
        {
            static async Task<WeakReference[]> RunAsync(SqlConnection conn)
            {
                TrackingLogger? logger = new TrackingLogger();
                ExecutionContext ctx = new ExecutionContext(DummyConnectionString);
                SqlConnectionProvider? provider = new SqlConnectionProvider(conn, logServerMessages: true, logger);
                SingleTransactionManager? tm = new SingleTransactionManager(provider, ctx, logger);
                SqlExecution? exec = new SqlExecution(ctx, tm, "   ", null, CommandType.Text, logger);

                WeakReference[] refs =
                {
                    new WeakReference(exec),
                    new WeakReference(tm),
                    new WeakReference(provider),
                    new WeakReference(logger)
                };

                try
                {
                    await exec.Execute();
                }
                finally
                {
                    await tm.DisposeAsync();
                    await provider.DisposeAsync();
                    exec = null;
                    tm = null;
                    provider = null;
                    logger = null;
                }

                return refs;
            }

            return RunAsync(externalConnection).GetAwaiter().GetResult();
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference[] RunRealOwnedChainViaSqlExecution(
            SqlExecution execution,
            List<WeakReference> chainRefs)
        {
            execution.Execute().GetAwaiter().GetResult();
            return chainRefs.ToArray();
        }

        [Fact]
        public void SqlExecution_FullRealOwnershipChains_ExternalAndOwnedConnections_NoLeak()
        {
            // Sub-scenario A: External SqlConnection -> SqlConnectionProvider -> SingleTransactionManager -> SqlExecution
            using SqlConnection externalConn = new SqlConnection(DummyConnectionString);
            WeakReference[] externalChainRefs = RunRealExternalOwnershipChain(externalConn);
            AssertCollected(externalChainRefs);
            Assert.Equal(DummyConnectionString, externalConn.ConnectionString);
            GC.KeepAlive(externalConn);

            // Sub-scenario B: SqlExecution owning SingleTransactionManager owning SqlConnectionProvider owning SqlConnection
            ExecutionContext ctx = new ExecutionContext(DummyConnectionString) { LogServerMessages = true };
            List<WeakReference> ownedChainRefs = new List<WeakReference>();
            SqlExecution ownedExecution = new SqlExecution(
                ctx,
                () =>
                {
                    TrackingLogger logger = new TrackingLogger();
                    SingleTransactionManager tm = new SingleTransactionManager(ctx, logger);
                    ISqlConnectionProvider internalProvider = GetPrivateField<ISqlConnectionProvider>(tm, "_connectionProvider");
                    ownedChainRefs.Add(new WeakReference(tm));
                    ownedChainRefs.Add(new WeakReference(internalProvider));
                    ownedChainRefs.Add(new WeakReference(internalProvider.Connection));
                    ownedChainRefs.Add(new WeakReference(logger));
                    return tm;
                },
                "   ",
                null,
                CommandType.Text,
                null);

            WeakReference[] refs = RunRealOwnedChainViaSqlExecution(ownedExecution, ownedChainRefs);
            Assert.Equal(4, refs.Length);
            AssertCollected(refs);
            GC.KeepAlive(ownedExecution);
        }

        #endregion

        #region 4. SqlHelperUtils & Sustained Heap Stability

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference[] CallBuildFinalQueryWithDisposableAndLargeInputs()
        {
            PayloadParameter payload = new PayloadParameter();
            DynamicParameters dyn = new DynamicParameters();
            dyn.Add("Id", 42);
            dyn.Add("Payload", payload.Blob);
            dyn.Add("OutVal", dbType: DbType.Int32, direction: ParameterDirection.Output);

            SqlParameter sqlParam = new SqlParameter("@Single", SqlDbType.NVarChar, 50)
            {
                Value = "hello"
            };

            DataTable tvp = new DataTable("dbo.TestTvp");
            tvp.Columns.Add("Id", typeof(int));
            tvp.Rows.Add(1);
            tvp.Rows.Add(2);
            DynamicParameters tvpDyn = new DynamicParameters();
            tvpDyn.Add("Items", tvp.AsTableValuedParameter("dbo.TestTvp"));

            string textSql = SqlHelperUtils.BuildFinalQuery("SELECT @Id, @Payload, @OutVal", dyn, CommandType.Text);
            string procSql = SqlHelperUtils.BuildFinalQuery("dbo.MyProc", sqlParam, CommandType.StoredProcedure);
            string tvpSql = SqlHelperUtils.BuildFinalQuery("dbo.MyTvpProc", tvpDyn, CommandType.StoredProcedure);

            Assert.NotEmpty(textSql);
            Assert.NotEmpty(procSql);
            Assert.NotEmpty(tvpSql);

            return new[]
            {
                new WeakReference(payload),
                new WeakReference(payload.Blob),
                new WeakReference(dyn),
                new WeakReference(sqlParam),
                new WeakReference(tvp),
                new WeakReference(tvpDyn)
            };
        }

        [Fact]
        public void SqlHelperUtils_BuildFinalQuery_DoesNotRetainParametersDataTableOrPayloads()
        {
            WeakReference[] refs = CallBuildFinalQueryWithDisposableAndLargeInputs();
            AssertCollected(refs);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void RunSustainedIteration(
            int index,
            SqlConnection externalConn,
            FakeConnectionProvider sharedProvider,
            SqlExecution ownedSqlExecution,
            FakeTransactionManager sharedExternalTm,
            ExecutionContext ctx,
            List<WeakReference> sampledRefs)
        {
            // 1. External SqlConnectionProvider (logServerMessages: true)
            WeakReference[] extProvRefs = CreateAndDisposeExternalProviderSync(externalConn, logServerMessages: true);

            // 2. Owned SqlConnectionProvider
            WeakReference[] ownedProvRefs = CreateAndDisposeOwnedProvider(
                useContextCtor: true,
                logServerMessages: true,
                useAsync: index % 2 == 0,
                doubleDispose: false);

            // 3. External-provider SingleTransactionManager
            WeakReference[] extTmRefs = RunExternalProviderTransactionManagerCase(
                sharedProvider,
                index % 2 == 0 ? ManagerOutcome.CommitAsync : ManagerOutcome.RollbackAsync);

            // 4. Owned-connection SingleTransactionManager
            WeakReference[] ownedTmRefs = CreateAndDisposeOwnedTransactionManager(
                logServerMessages: true,
                useAsync: index % 2 == 0);

            // 5. Owned-transaction SqlExecution reused
            ownedSqlExecution.Execute().GetAwaiter().GetResult();

            // 6. External-transaction SqlExecution short-lived
            SqlExecution shortExec = new SqlExecution(ctx, sharedExternalTm, "SELECT 1", new PayloadParameter(), CommandType.Text, null);
            shortExec.Execute().GetAwaiter().GetResult();

            if (index % 50 == 0)
            {
                sampledRefs.AddRange(extProvRefs);
                sampledRefs.AddRange(ownedProvRefs);
                sampledRefs.AddRange(extTmRefs);
                sampledRefs.AddRange(ownedTmRefs);
                sampledRefs.Add(new WeakReference(shortExec));
            }
        }

        [Fact]
        public void SustainedIterations_AllOwnershipModes_NoUnboundedMemoryGrowth()
        {
            using SqlConnection externalConn = new SqlConnection(DummyConnectionString);
            FakeConnectionProvider sharedProvider = new FakeConnectionProvider();
            FakeTransactionManager sharedExternalTm = new FakeTransactionManager();
            ExecutionContext ctx = new ExecutionContext(DummyConnectionString) { LogServerMessages = true };
            List<WeakReference> ownedTmRefs = new List<WeakReference>();
            SqlExecution ownedSqlExecution = new SqlExecution(
                ctx,
                () =>
                {
                    FakeTransactionManager tm = new FakeTransactionManager();
                    if (ownedTmRefs.Count < 20)
                        ownedTmRefs.Add(new WeakReference(tm));
                    return tm;
                },
                "SELECT 1",
                null,
                CommandType.Text,
                null);

            try
            {
                List<WeakReference> warmupSamples = new List<WeakReference>();
                for (int w = 0; w < 20; w++)
                {
                    RunSustainedIteration(w, externalConn, sharedProvider, ownedSqlExecution, sharedExternalTm, ctx, warmupSamples);
                }
                warmupSamples.Clear();
                ownedTmRefs.Clear();

                ForceFullGc();
                long baselineBytes = GC.GetTotalMemory(forceFullCollection: true);

                List<WeakReference> sampledRefs = new List<WeakReference>();
                for (int i = 0; i < 500; i++)
                {
                    RunSustainedIteration(i, externalConn, sharedProvider, ownedSqlExecution, sharedExternalTm, ctx, sampledRefs);
                }

                AssertCollected(sampledRefs.Concat(ownedTmRefs).ToArray());

                long finalBytes = GC.GetTotalMemory(forceFullCollection: true);
                long deltaBytes = finalBytes - baselineBytes;
                Assert.True(
                    deltaBytes < 5 * 1024 * 1024,
                    $"Expected managed memory delta < 5 MB after 500 iterations, but observed {deltaBytes / (1024.0 * 1024.0):F2} MB (baseline={baselineBytes}, final={finalBytes}).");

                GC.KeepAlive(externalConn);
                GC.KeepAlive(sharedProvider);
                GC.KeepAlive(sharedExternalTm);
                GC.KeepAlive(ownedSqlExecution);
            }
            finally
            {
                sharedProvider.DisposeOwnedConnection();
            }
        }

        #endregion
    }
}
