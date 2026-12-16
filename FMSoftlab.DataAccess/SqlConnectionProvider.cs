using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using System;
using System.Data;
using System.Threading;
using System.Threading.Tasks;

namespace FMSoftlab.DataAccess
{
    public interface ISqlConnectionProvider : IDisposable, IAsyncDisposable
    {
        SqlConnection Connection { get; }
        IDbTransaction BeginTransaction(IsolationLevel iso);
        Task<IDbTransaction> BeginTransactionAsync(IsolationLevel iso, CancellationToken cancellationToken = default);
        void Open();
        Task OpenAsync(CancellationToken cancellationToken = default);
        Task CloseAsync();
    }

    public class SqlConnectionProvider : IDisposable, ISqlConnectionProvider
    {
        private readonly bool _ownsConnection;
        private readonly SqlConnection _sqlConnection;
        private readonly ILogger? _log;
        private bool _subscribedInfoMessage;
        private bool _disposed;
        public SqlConnectionProvider(SqlConnection sqlConnection, bool logServerMessages, ILogger? log)
        {
            if (sqlConnection is null)
                throw new ArgumentNullException(nameof(sqlConnection));

            _sqlConnection = sqlConnection;
            _ownsConnection=false;
            _log=log;
            if (logServerMessages)
            {
                _sqlConnection.InfoMessage += OnInfoMessage;
                _subscribedInfoMessage = true;
            }
        }
        public SqlConnectionProvider(IExecutionContext executionContext, ILogger? log)
        {
            if (executionContext is null)
                throw new ArgumentNullException(nameof(executionContext));

            SqlConnection con = new SqlConnection(executionContext.ConnectionString);
            _sqlConnection = con;
            _ownsConnection = true;
            _log=log;
            if (executionContext.LogServerMessages)
            {
                _sqlConnection.InfoMessage += OnInfoMessage;
                _subscribedInfoMessage = true;
            }
        }
        public SqlConnectionProvider(string connectionString, ILogger? log) : this(new ExecutionContext(connectionString), log)
        {

        }

        public IDbTransaction BeginTransaction(IsolationLevel iso)
        {
            Open();
            _log?.LogTrace("Begin transaction with isolation level {IsolationLevel}", iso);
            return _sqlConnection.BeginTransaction(iso);
        }
        public async Task<IDbTransaction> BeginTransactionAsync(IsolationLevel iso, CancellationToken cancellationToken = default)
        {
            await OpenAsync(cancellationToken);
            _log?.LogTrace("Begin transaction async with isolation level {IsolationLevel}", iso);
            return await _sqlConnection.BeginTransactionAsync(iso, cancellationToken);
        }

        private void OnInfoMessage(object sender, SqlInfoMessageEventArgs e)
        {
            if (e is null)
                return;

            if (e.Errors is null || e.Errors.Count == 0)
            {
                _log?.LogDebug("{Message}", e.Message);
                return;
            }

            foreach (SqlError info in e.Errors)
            {
                if (info.Class > 10)
                {
                    _log?.LogError("{Message} Procedure:{Procedure}, Line:{LineNumber}, Server:{Server}, Severity:{Severity}",
                        info.Message, info.Procedure, info.LineNumber, info.Server, info.Class);
                }
                else
                {
                    _log?.LogDebug("{Message} Procedure:{Procedure}, Line:{LineNumber}, Server:{Server}, Severity:{Severity}",
                        info.Message, info.Procedure, info.LineNumber, info.Server, info.Class);
                }
            }
        }
        private void ValidateConnection()
        {
            if (_sqlConnection is null)
                throw new InvalidOperationException("No connection defined.");
            if (string.IsNullOrWhiteSpace(_sqlConnection.ConnectionString))
                throw new InvalidOperationException("No connection string defined.");
        }

        public void Open()
        {
            ValidateConnection();
            if (_sqlConnection.State == ConnectionState.Closed)
            {
                _log?.LogTrace("Opening connection to DataSource:{DataSource}, Database:{Database}...", _sqlConnection.DataSource, _sqlConnection.Database);
                _sqlConnection.Open();
                _log?.LogTrace("Opened connection to DataSource:{DataSource}, Database:{Database}, ServerProcessId:{ServerProcessId}, ClientConnectionId:{ClientConnectionId}", _sqlConnection.DataSource, _sqlConnection.Database, _sqlConnection.ServerProcessId, _sqlConnection.ClientConnectionId);
            }
            if (_sqlConnection.State == ConnectionState.Broken)
            {
                _log?.LogTrace("Connection is broken, reopening DataSource:{DataSource}, Database:{Database}...", _sqlConnection.DataSource, _sqlConnection.Database);
                _sqlConnection.Close();
                _sqlConnection.Open();
                _log?.LogTrace("Connection was broken, reopened DataSource:{DataSource}, Database:{Database}, ServerProcessId:{ServerProcessId}, ClientConnectionId:{ClientConnectionId}", _sqlConnection.DataSource, _sqlConnection.Database, _sqlConnection.ServerProcessId, _sqlConnection.ClientConnectionId);
            }
        }
        public void Close()
        {
            ValidateConnection();
            if (!_ownsConnection)
            {
                _log?.LogTrace("Connection not owned, will not close");
                return;
            }
            if (_sqlConnection.State == ConnectionState.Open)
            {
                _log?.LogTrace("Closing connection to DataSource:{DataSource}, Database:{Database}...", _sqlConnection.DataSource, _sqlConnection.Database);
                _sqlConnection.Close();
            }
            if (_sqlConnection.State == ConnectionState.Broken)
            {
                _log?.LogTrace("Connection broken, closing connection to DataSource:{DataSource}, Database:{Database}...", _sqlConnection.DataSource, _sqlConnection.Database);
                _sqlConnection.Close();
            }
        }

        public async Task OpenAsync(CancellationToken cancellationToken = default)
        {
            ValidateConnection();
            if (_sqlConnection.State == ConnectionState.Closed)
            {
                _log?.LogTrace("Opening connection to DataSource:{DataSource}, Database:{Database}...", _sqlConnection.DataSource, _sqlConnection.Database);
                await _sqlConnection.OpenAsync(cancellationToken);
                _log?.LogTrace("Opened connection to DataSource:{DataSource}, Database:{Database}, ServerProcessId:{ServerProcessId}, ClientConnectionId:{ClientConnectionId}", _sqlConnection.DataSource, _sqlConnection.Database, _sqlConnection.ServerProcessId, _sqlConnection.ClientConnectionId);
            }
            if (_sqlConnection.State == ConnectionState.Broken)
            {
                _log?.LogTrace("Connection is broken, reopening DataSource:{DataSource}, Database:{Database}...", _sqlConnection.DataSource, _sqlConnection.Database);
                await _sqlConnection.CloseAsync();
                await _sqlConnection.OpenAsync(cancellationToken);
                _log?.LogTrace("Connection was broken, reopened DataSource:{DataSource}, Database:{Database}, ServerProcessId:{ServerProcessId}, ClientConnectionId:{ClientConnectionId}", _sqlConnection.DataSource, _sqlConnection.Database, _sqlConnection.ServerProcessId, _sqlConnection.ClientConnectionId);
            }
        }
        public void Dispose()
        {
            if (_disposed)
                return;
            _disposed = true;

            if (_subscribedInfoMessage)
            {
                _sqlConnection.InfoMessage -= OnInfoMessage;
                _subscribedInfoMessage = false;
            }

            if (!_ownsConnection)
            {
                _log?.LogTrace("Connection not owned, will not dispose");
                return;
            }
            try
            {
                if (_sqlConnection.State != ConnectionState.Closed)
                {
                    Close();
                }
            }
            finally
            {
                _sqlConnection.Dispose();
                _log?.LogTrace("Connection disposed");
            }
        }
        public async Task CloseAsync()
        {
            ValidateConnection();
            if (!_ownsConnection)
            {
                _log?.LogTrace("Connection not owned, will not close");
                return;
            }
            if (_sqlConnection.State == ConnectionState.Open)
            {
                _log?.LogTrace("Closing connection to DataSource:{DataSource}, Database:{Database}...", _sqlConnection.DataSource, _sqlConnection.Database);
                await _sqlConnection.CloseAsync();
            }
            if (_sqlConnection.State == ConnectionState.Broken)
            {
                _log?.LogTrace("Connection broken, closing connection to DataSource:{DataSource}, Database:{Database}...", _sqlConnection.DataSource, _sqlConnection.Database);
                await _sqlConnection.CloseAsync();
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (_disposed)
                return;
            _disposed = true;

            if (_subscribedInfoMessage)
            {
                _sqlConnection.InfoMessage -= OnInfoMessage;
                _subscribedInfoMessage = false;
            }

            if (!_ownsConnection)
            {
                _log?.LogTrace("Connection not owned, will not dispose");
                return;
            }
            try
            {
                if (_sqlConnection.State != ConnectionState.Closed)
                {
                    await CloseAsync();
                }
            }
            finally
            {
                await _sqlConnection.DisposeAsync();
                _log?.LogTrace("Connection disposed asynchronously");
            }
        }
        public SqlConnection Connection { get { return _sqlConnection; } }
    }
}