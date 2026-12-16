using Dapper;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;


namespace FMSoftlab.DataAccess
{
    public class SqlExecution
    {
        private readonly bool _ownsTransaction;
        private readonly ISingleTransactionManager? _externalTransactionManager;
        private readonly Func<ISingleTransactionManager>? _transactionManagerFactory;
        private readonly string _sql;
        private readonly object? _parameters;
        private readonly CommandType _commandType;
        private readonly IExecutionContext _executionContext;
        private readonly ILogger? _log;

        public SqlExecution(IExecutionContext executionContext, string sql, object? parameters, CommandType commandType, ILogger? log)
            : this(executionContext, () => new SingleTransactionManager(executionContext, log), sql, parameters, commandType, log)
        {
        }

        public SqlExecution(IExecutionContext executionContext, string sql, object? parameters, ILogger? log)
            : this(executionContext, sql, parameters, CommandType.StoredProcedure, log)
        {
        }

        internal SqlExecution(
            IExecutionContext executionContext,
            Func<ISingleTransactionManager> transactionManagerFactory,
            string sql,
            object? parameters,
            CommandType commandType,
            ILogger? log)
        {
            if (executionContext is null)
                throw new ArgumentNullException(nameof(executionContext));
            if (transactionManagerFactory is null)
                throw new ArgumentNullException(nameof(transactionManagerFactory));

            _executionContext = executionContext;
            _transactionManagerFactory = transactionManagerFactory;
            _externalTransactionManager = null;
            _sql = sql;
            _parameters = parameters;
            _commandType = commandType;
            _log = log;
            _ownsTransaction = true;
        }

        public SqlExecution(IExecutionContext executionContext, ISingleTransactionManager singleTransactionManager, string sql, object? parameters, CommandType commandType, ILogger? log)
        {
            if (executionContext is null)
                throw new ArgumentNullException(nameof(executionContext));
            if (singleTransactionManager is null)
                throw new ArgumentNullException(nameof(singleTransactionManager));

            _executionContext = executionContext;
            _sql = sql;
            _parameters = parameters;
            _commandType = commandType;
            _log = log;
            _externalTransactionManager = singleTransactionManager;
            _transactionManagerFactory = null;
            _ownsTransaction = false;
        }

        public SqlExecution(IExecutionContext executionContext, ISingleTransactionManager singleTransactionManager, string sql, object? parameters, ILogger? log)
            : this(executionContext, singleTransactionManager, sql, parameters, CommandType.StoredProcedure, log)
        {
        }

        private ISingleTransactionManager AcquireTransactionManager()
        {
            return _ownsTransaction
                ? _transactionManagerFactory!()
                : _externalTransactionManager!;
        }

        private CommandDefinition CreateCommandDefinition(IDbTransaction? transaction, CancellationToken cancellationToken)
        {
            return new CommandDefinition(
                _sql,
                _parameters,
                transaction: transaction,
                commandTimeout: _executionContext.CommandTimeout,
                commandType: _commandType,
                cancellationToken: cancellationToken);
        }

        public async Task Execute(CancellationToken cancellationToken = default)
        {
            ISingleTransactionManager transactionManager = AcquireTransactionManager();
            try
            {
                await transactionManager.Execute(_ownsTransaction, _sql, _parameters, async (connection, transaction) =>
                {
                    await connection.ExecuteAsync(CreateCommandDefinition(transaction, cancellationToken));
                }, _commandType, cancellationToken);
            }
            finally
            {
                if (_ownsTransaction)
                {
                    await transactionManager.DisposeAsync();
                }
            }
        }
        public async Task<IEnumerable<T>> Query<T>(CancellationToken cancellationToken = default)
        {
            IEnumerable<T> res = Enumerable.Empty<T>();
            ISingleTransactionManager transactionManager = AcquireTransactionManager();
            try
            {
                await transactionManager.Execute(_ownsTransaction, _sql, _parameters, async (connection, transaction) =>
                {
                    res = await connection.QueryAsync<T>(CreateCommandDefinition(transaction, cancellationToken));
                }, _commandType, cancellationToken);
                return res;
            }
            finally
            {
                if (_ownsTransaction)
                {
                    await transactionManager.DisposeAsync();
                }
            }
        }
        public async IAsyncEnumerable<T> QueryUnbufferedAsync<T>(
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            ISingleTransactionManager transactionManager = AcquireTransactionManager();
            try
            {
                await foreach (var item in transactionManager.ExecuteStream(
                    _ownsTransaction,
                    _sql,
                    _parameters,
                    (connection, transaction) => connection.QueryUnbufferedAsync<T>(
                        _sql,
                        _parameters,
                        transaction: transaction,
                        commandTimeout: _executionContext.CommandTimeout,
                        commandType: _commandType),
                    cancellationToken,
                    _commandType))
                {
                    yield return item;
                }
            }
            finally
            {
                if (_ownsTransaction)
                {
                    await transactionManager.DisposeAsync();
                }
            }
        }
        public IAsyncEnumerable<dynamic> QueryUnbufferedAsync(CancellationToken cancellationToken = default)
        {
            return QueryUnbufferedAsync<dynamic>(cancellationToken);
        }
        public async Task<IEnumerable<dynamic>> Query(CancellationToken cancellationToken = default)
        {
            return await Query<dynamic>(cancellationToken);
        }
        public async Task<T?> FirstOrDefault<T>(CancellationToken cancellationToken = default)
        {
            T? res = default;
            ISingleTransactionManager transactionManager = AcquireTransactionManager();
            try
            {
                await transactionManager.Execute(_ownsTransaction, _sql, _parameters, async (connection, transaction) =>
                {
                    res = await connection.QueryFirstOrDefaultAsync<T>(CreateCommandDefinition(transaction, cancellationToken));
                }, _commandType, cancellationToken);
                return res;
            }
            finally
            {
                if (_ownsTransaction)
                {
                    await transactionManager.DisposeAsync();
                }
            }
        }
        public async Task QueryMultiple(Func<SqlMapper.GridReader, Task> action, CancellationToken cancellationToken = default)
        {
            ISingleTransactionManager transactionManager = AcquireTransactionManager();
            try
            {
                await transactionManager.Execute(_ownsTransaction, _sql, _parameters, async (connection, transaction) =>
                {
                    using (var reader = await connection.QueryMultipleAsync(CreateCommandDefinition(transaction, cancellationToken)))
                    {
                        _log?.LogDebug("QueryMultiple: {sql}", _sql);
                        await action(reader);
                    }
                }, _commandType, cancellationToken);
            }
            finally
            {
                if (_ownsTransaction)
                {
                    await transactionManager.DisposeAsync();
                }
            }
        }
        public async Task<T?> ExecuteScalar<T>(CancellationToken cancellationToken = default)
        {
            T? res = default;
            ISingleTransactionManager transactionManager = AcquireTransactionManager();
            try
            {
                await transactionManager.Execute(_ownsTransaction, _sql, _parameters, async (connection, transaction) =>
                {
                    res = await connection.ExecuteScalarAsync<T>(CreateCommandDefinition(transaction, cancellationToken));
                }, _commandType, cancellationToken);
                return res;
            }
            finally
            {
                if (_ownsTransaction)
                {
                    await transactionManager.DisposeAsync();
                }
            }
        }
        public async Task<object?> ExecuteScalar(CancellationToken cancellationToken = default)
        {
            return await ExecuteScalar<object>(cancellationToken);
        }
    }
}