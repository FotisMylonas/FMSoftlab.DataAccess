using Dapper;
using FMSoftlab.Logging;
using Microsoft.Data.SqlClient;
using Microsoft.Data.SqlClient.Server;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Data.SqlTypes;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace FMSoftlab.DataAccess
{
    public interface ISingleTransactionManager : IDisposable, IAsyncDisposable
    {
        void Commit();
        Task CommitAsync(CancellationToken cancellationToken = default);
        void Rollback();
        Task RollbackAsync(CancellationToken cancellationToken = default);
        IDbTransaction BeginTransaction();
        Task<IDbTransaction> BeginTransactionAsync(CancellationToken cancellationToken = default);
        Task Execute(
            bool startsTransaction,
            string sql,
            object? parameters,
            Func<IDbConnection, IDbTransaction?, Task> execute,
            CommandType commandType = CommandType.Text,
            CancellationToken cancellationToken = default);
        IAsyncEnumerable<T> ExecuteStream<T>(
            bool startsTransaction,
            string sql,
            object? parameters,
            Func<DbConnection, DbTransaction?, IAsyncEnumerable<T>> execute,
            CancellationToken cancellationToken = default,
            CommandType commandType = CommandType.Text);
    }
    public class SingleTransactionManager : ISingleTransactionManager, IDisposable
    {
        private IDbTransaction? _transaction;
        private ISqlConnectionProvider _connectionProvider;
        private IExecutionContext _executionContext;
        private ILogger? _log;
        private readonly bool _ownsConnection;

        public SingleTransactionManager(ISqlConnectionProvider connectionProvider, IExecutionContext executionContext, ILogger? log)
        {
            _connectionProvider=connectionProvider;
            _executionContext =executionContext;
            _transaction=null;
            _log =log;
            _ownsConnection=false;
        }
        public SingleTransactionManager(IExecutionContext executionContext, ILogger? log)
        {
            _executionContext =executionContext;
            _transaction=null;
            _log =log;
            _connectionProvider=new SqlConnectionProvider(executionContext, _log);
            _ownsConnection=true;
        }

        public IDbTransaction BeginTransaction()
        {
            if (_transaction is null)
            {
                _transaction=_connectionProvider.BeginTransaction(_executionContext.IsolationLevel);
            }
            return _transaction;
        }
        public async Task<IDbTransaction> BeginTransactionAsync(CancellationToken cancellationToken = default)
        {
            if (_transaction is null)
            {
                _transaction=await _connectionProvider.BeginTransactionAsync(_executionContext.IsolationLevel, cancellationToken);
            }
            return _transaction;
        }
        public void Commit()
        {
            if (_executionContext.TransactionMode == TransactionMode.RollbackOnly)
            {
                if (_transaction != null)
                {
                    try
                    {
                        RollbackInternal(isExpectedRollback: true);
                    }
                    catch (Exception rollbackEx)
                    {
                        _log?.LogAllErrors(rollbackEx);
                    }
                }
                throw new InvalidOperationException("Cannot commit a transaction when ExecutionContext.TransactionMode is RollbackOnly.");
            }

            if (_transaction==null)
            {
                return;
            }
            try
            {
                try
                {
                    _transaction.Commit();
                    _log?.LogTrace("SingleTransactionManager, Transaction Committed!");
                }
                finally
                {
                    try
                    {
                        _transaction.Dispose();
                        _log?.LogTrace("SingleTransactionManager, Transaction disposed!");
                    }
                    finally
                    {
                        _transaction=null;
                    }
                }
            }
            catch (Exception ex)
            {
                _log?.LogAllErrors(ex);
                throw;
            }
        }
        public void Rollback()
        {
            RollbackInternal(isExpectedRollback: false);
        }
        private void RollbackInternal(bool isExpectedRollback)
        {
            if (_transaction==null)
            {
                return;
            }
            try
            {
                try
                {
                    _transaction.Rollback();
                    if (isExpectedRollback)
                        _log?.LogTrace("SingleTransactionManager, RollbackOnly transaction rolled back.");
                    else
                        _log?.LogWarning("SingleTransactionManager, Transaction rollback!");
                }
                finally
                {
                    try
                    {
                        _transaction.Dispose();
                        _log?.LogTrace("SingleTransactionManager, Transaction disposed!");
                    }
                    finally
                    {
                        _transaction=null;
                    }
                }
            }
            catch (Exception ex)
            {
                _log?.LogAllErrors(ex);
                throw;
            }
        }
        public async Task CommitAsync(CancellationToken cancellationToken = default)
        {
            if (_executionContext.TransactionMode == TransactionMode.RollbackOnly)
            {
                if (_transaction != null)
                {
                    try
                    {
                        await RollbackInternalAsync(isExpectedRollback: true, CancellationToken.None);
                    }
                    catch (Exception rollbackEx)
                    {
                        _log?.LogAllErrors(rollbackEx);
                    }
                }
                throw new InvalidOperationException("Cannot commit a transaction when ExecutionContext.TransactionMode is RollbackOnly.");
            }

            if (_transaction == null)
            {
                return;
            }
            try
            {
                try
                {
                    if (_transaction is DbTransaction dbTx)
                        await dbTx.CommitAsync(cancellationToken);
                    else
                        _transaction.Commit();
                    _log?.LogTrace("SingleTransactionManager, Transaction Committed!");
                }
                finally
                {
                    try
                    {
                        if (_transaction is IAsyncDisposable asyncTx)
                            await asyncTx.DisposeAsync();
                        else
                            _transaction.Dispose();
                        _log?.LogTrace("SingleTransactionManager, Transaction disposed!");
                    }
                    finally
                    {
                        _transaction = null;
                    }
                }
            }
            catch (Exception ex)
            {
                _log?.LogAllErrors(ex);
                throw;
            }
        }
        public Task RollbackAsync(CancellationToken cancellationToken = default)
        {
            return RollbackInternalAsync(isExpectedRollback: false, cancellationToken);
        }
        private async Task RollbackInternalAsync(bool isExpectedRollback, CancellationToken cancellationToken)
        {
            if (_transaction == null)
            {
                return;
            }
            try
            {
                try
                {
                    if (_transaction is DbTransaction dbTx)
                        await dbTx.RollbackAsync(cancellationToken);
                    else
                        _transaction.Rollback();

                    if (isExpectedRollback)
                        _log?.LogTrace("SingleTransactionManager, RollbackOnly transaction rolled back.");
                    else
                        _log?.LogWarning("SingleTransactionManager, Transaction rollback!");
                }
                finally
                {
                    try
                    {
                        if (_transaction is IAsyncDisposable asyncTx)
                            await asyncTx.DisposeAsync();
                        else
                            _transaction.Dispose();
                        _log?.LogTrace("SingleTransactionManager, Transaction disposed!");
                    }
                    finally
                    {
                        _transaction = null;
                    }
                }
            }
            catch (Exception ex)
            {
                _log?.LogAllErrors(ex);
                throw;
            }
        }
        public async Task Execute(
            bool newTransaction,
            string sql,
            object? parameters,
            Func<IDbConnection, IDbTransaction?, Task> execute,
            CommandType commandType = CommandType.Text,
            CancellationToken cancellationToken = default)
        {
            if (string.IsNullOrWhiteSpace(sql))
                return;

            bool startTx = newTransaction && _executionContext.TransactionMode != TransactionMode.None;
            bool rollbackOnly = startTx && _executionContext.TransactionMode == TransactionMode.RollbackOnly;
            try
            {
                _log?.LogTrace("SingleTransactionManager, newTransaction:{newTransaction}, startTx:{startTx}, rollbackOnly:{rollbackOnly}", newTransaction, startTx, rollbackOnly);
                if (startTx)
                    await BeginTransactionAsync(cancellationToken);
                else
                    await _connectionProvider.OpenAsync(cancellationToken);

                if (_log?.IsEnabled(LogLevel.Trace) == true)
                {
                    string tracesqltext = SqlHelperUtils.BuildFinalQuery(sql, parameters, commandType);
                    _log.LogTrace("SingleTransactionManager, Will execute sql, DataSource:{DataSource}, Database:{Database}, newTransaction:{newTransaction}, " +
                        "isolation level:{isolation}, ServerProcessId:{ServerProcessId}, clientconnectionid:{clientconnectionid}" + Environment.NewLine +
                        "sql:{sql}",
                        _connectionProvider.Connection.DataSource,
                        _connectionProvider.Connection.Database,
                        startTx,
                        _transaction?.IsolationLevel,
                        _connectionProvider.Connection.ServerProcessId,
                        _connectionProvider.Connection.ClientConnectionId,
                        tracesqltext);
                }

                await execute(_connectionProvider.Connection, _transaction);
                if (startTx)
                {
                    if (rollbackOnly)
                        await RollbackInternalAsync(isExpectedRollback: true, CancellationToken.None);
                    else
                        await CommitAsync(cancellationToken);
                }
            }
            catch (OperationCanceledException)
            {
                _log?.LogDebug("SingleTransactionManager, Execute cancelled");
                if (startTx)
                {
                    try
                    {
                        await RollbackAsync(CancellationToken.None);
                    }
                    catch (Exception rollbackEx)
                    {
                        _log?.LogAllErrors(rollbackEx);
                    }
                }
                throw;
            }
            catch (Exception ex)
            {
                string tracesqltext = SqlHelperUtils.BuildFinalQuery(sql, parameters, commandType);
                _log?.LogAllErrors(ex, tracesqltext);
                if (startTx)
                {
                    try
                    {
                        await RollbackAsync(CancellationToken.None);
                    }
                    catch (Exception rollbackEx)
                    {
                        _log?.LogAllErrors(rollbackEx);
                    }
                }
                throw;
            }
        }
        public async IAsyncEnumerable<T> ExecuteStream<T>(
            bool newTransaction,
            string sql,
            object? parameters,
            Func<DbConnection, DbTransaction?, IAsyncEnumerable<T>> execute,
            [EnumeratorCancellation] CancellationToken cancellationToken = default,
            CommandType commandType = CommandType.Text)
        {
            if (string.IsNullOrWhiteSpace(sql))
                yield break;

            bool startTx = newTransaction && _executionContext.TransactionMode != TransactionMode.None;
            bool rollbackOnly = startTx && _executionContext.TransactionMode == TransactionMode.RollbackOnly;
            IAsyncEnumerator<T>? enumerator = null;
            bool completed = false;
            bool faulted = false;

            try
            {
                try
                {
                    _log?.LogTrace("SingleTransactionManager, ExecuteStream newTransaction:{newTransaction}, startTx:{startTx}", newTransaction, startTx);

                    if (startTx)
                        await BeginTransactionAsync(cancellationToken);
                    else
                        await _connectionProvider.OpenAsync(cancellationToken);

                    if (_log?.IsEnabled(LogLevel.Trace) == true)
                    {
                        string tracesqltext = SqlHelperUtils.BuildFinalQuery(sql, parameters, commandType);
                        _log.LogTrace(
                            "SingleTransactionManager, Will stream sql, DataSource:{DataSource}, Database:{Database}, newTransaction:{newTransaction}, " +
                            "isolation level:{isolation}, ServerProcessId:{ServerProcessId}, clientconnectionid:{clientconnectionid}" + Environment.NewLine +
                            "sql:{sql}",
                            _connectionProvider.Connection.DataSource,
                            _connectionProvider.Connection.Database,
                            startTx,
                            _transaction?.IsolationLevel,
                            _connectionProvider.Connection.ServerProcessId,
                            _connectionProvider.Connection.ClientConnectionId,
                            tracesqltext);
                    }

                    enumerator = execute(_connectionProvider.Connection, _transaction as DbTransaction)
                        .GetAsyncEnumerator(cancellationToken);
                }
                catch (OperationCanceledException)
                {
                    faulted = true;
                    _log?.LogDebug("SingleTransactionManager, ExecuteStream cancelled");
                    throw;
                }
                catch (Exception ex)
                {
                    faulted = true;
                    string tracesqltext = SqlHelperUtils.BuildFinalQuery(sql, parameters, commandType);
                    _log?.LogAllErrors(ex, tracesqltext);
                    throw;
                }

                while (true)
                {
                    bool hasNext;
                    try
                    {
                        hasNext = await enumerator.MoveNextAsync();
                    }
                    catch (OperationCanceledException)
                    {
                        faulted = true;
                        _log?.LogDebug("SingleTransactionManager, ExecuteStream cancelled");
                        throw;
                    }
                    catch (Exception ex)
                    {
                        faulted = true;
                        string tracesqltext = SqlHelperUtils.BuildFinalQuery(sql, parameters, commandType);
                        _log?.LogAllErrors(ex, tracesqltext);
                        throw;
                    }

                    if (!hasNext)
                        break;

                    yield return enumerator.Current;
                }

                completed = true;
            }
            finally
            {
                if (enumerator != null)
                {
                    try
                    {
                        await enumerator.DisposeAsync();
                    }
                    catch (Exception disposeEx)
                    {
                        _log?.LogAllErrors(disposeEx);
                        if (!faulted)
                            throw;
                    }
                }

                if (startTx)
                {
                    if (completed && !rollbackOnly)
                    {
                        await CommitAsync(CancellationToken.None);
                    }
                    else if (completed && rollbackOnly)
                    {
                        try
                        {
                            await RollbackInternalAsync(isExpectedRollback: true, CancellationToken.None);
                        }
                        catch (Exception rollbackEx)
                        {
                            _log?.LogAllErrors(rollbackEx);
                        }
                    }
                    else
                    {
                        try
                        {
                            await RollbackAsync(CancellationToken.None);
                        }
                        catch (Exception rollbackEx)
                        {
                            _log?.LogAllErrors(rollbackEx);
                        }
                    }
                }
            }
        }
        public async ValueTask DisposeAsync()
        {
            _log?.LogTrace("SingleTransactionManager, Disposing asynchronously...");
            try
            {
                try
                {
                    await RollbackInternalAsync(_executionContext.TransactionMode == TransactionMode.RollbackOnly, CancellationToken.None);
                }
                catch (Exception ex)
                {
                    _log?.LogAllErrors(ex);
                }
            }
            finally
            {
                if (_ownsConnection && _connectionProvider != null)
                {
                    await _connectionProvider.DisposeAsync();
                }
            }
        }
        public void Dispose()
        {
            _log?.LogTrace("SingleTransactionManager, Disposing...");
            try
            {
                try
                {
                    RollbackInternal(_executionContext.TransactionMode == TransactionMode.RollbackOnly);
                }
                catch (Exception ex)
                {
                    _log?.LogAllErrors(ex);
                }
            }
            finally
            {
                if (_ownsConnection)
                {
                    _connectionProvider?.Dispose();
                }
            }
        }
    }
    public static class SqlHelperUtils
    {
        private sealed class ParameterSnapshot
        {
            public string? Name { get; set; }
            public SqlDbType SqlDbType { get; set; }
            public ParameterDirection Direction { get; set; }
            public int Size { get; set; }
            public byte Precision { get; set; }
            public byte Scale { get; set; }
            public string? TypeName { get; set; }
            public object? Value { get; set; }
        }

        public static string BuildFinalQuery(string? commandText, object? parameters)
        {
            return BuildFinalQuery(commandText, parameters, CommandType.Text);
        }

        public static string BuildFinalQuery(string? commandText, object? parameters, CommandType commandType)
        {
            if (string.IsNullOrWhiteSpace(commandText))
                return string.Empty;

            if (parameters is null)
                return commandType == CommandType.StoredProcedure ? $"exec {commandText}" : commandText;

            var (effectiveSql, extracted) = ExtractParameters(commandText, parameters, commandType);
            if (extracted.Count == 0)
                return commandType == CommandType.StoredProcedure ? $"exec {effectiveSql}" : effectiveSql;

            var sb = new StringBuilder();
            var outputVars = new List<string>();
            var procAssignments = new List<string>();
            var textDeclarations = new List<string>();
            var textAssignments = new List<string>();
            string? returnVar = null;
            int outIndex = 1;

            foreach (ParameterSnapshot param in extracted)
            {
                string paramName = NormalizeParamName(param.Name);
                string sqlType = GetSqlType(param);

                if (param.Direction == ParameterDirection.ReturnValue)
                {
                    if (commandType == CommandType.StoredProcedure)
                    {
                        returnVar = $"@p{outIndex++}";
                        sb.AppendLine($"declare {returnVar} int");
                        outputVars.Add(returnVar);
                    }
                    continue;
                }

                if (param.SqlDbType == SqlDbType.Structured)
                {
                    string localVar = $"@p{outIndex++}";
                    string tvpTypeName = ResolveTvpTypeName(param);
                    sb.AppendLine($"declare {localVar} {tvpTypeName}");
                    AppendTvpInserts(sb, localVar, param.Value);

                    textDeclarations.Add($"{paramName} {tvpTypeName} READONLY");
                    textAssignments.Add($"{paramName}={localVar}");
                    procAssignments.Add($"{paramName}={localVar}");
                    continue;
                }

                bool isOutput = param.Direction == ParameterDirection.Output || param.Direction == ParameterDirection.InputOutput;
                if (isOutput)
                {
                    string localVar = $"@p{outIndex++}";
                    string initValue = param.Direction == ParameterDirection.InputOutput ? FormatValue(param) : "NULL";
                    sb.AppendLine($"declare {localVar} {sqlType}");
                    sb.AppendLine($"set {localVar}={initValue}");
                    outputVars.Add(localVar);

                    textDeclarations.Add($"{paramName} {sqlType} output");
                    textAssignments.Add($"{paramName}={localVar} output");
                    procAssignments.Add($"{paramName}={localVar} output");
                }
                else
                {
                    string formattedValue = FormatValue(param);
                    textDeclarations.Add($"{paramName} {sqlType}");
                    textAssignments.Add($"{paramName}={formattedValue}");
                    procAssignments.Add($"{paramName}={formattedValue}");
                }
            }

            if (commandType == CommandType.StoredProcedure)
            {
                string execPrefix = returnVar != null ? $"exec {returnVar}={effectiveSql}" : $"exec {effectiveSql}";
                if (procAssignments.Count > 0)
                    sb.AppendLine($"{execPrefix} {string.Join(",", procAssignments)}");
                else
                    sb.AppendLine(execPrefix);
            }
            else if (textAssignments.Count == 0)
            {
                sb.AppendLine(effectiveSql);
            }
            else
            {
                string escapedSql = effectiveSql.Replace("'", "''");
                string declList = string.Join(",", textDeclarations).Replace("'", "''");
                string assignList = string.Join(",", textAssignments);
                sb.AppendLine($"exec sp_executesql N'{escapedSql}',N'{declList}',{assignList}");
            }

            if (outputVars.Count > 0)
                sb.AppendLine($"select {string.Join(",", outputVars)}");

            return sb.ToString().TrimEnd();
        }

        private static string ResolveTvpTypeName(ParameterSnapshot param)
        {
            if (!string.IsNullOrWhiteSpace(param.TypeName))
                return param.TypeName;

            if (param.Value is DataTable dt && !string.IsNullOrWhiteSpace(dt.TableName))
                return dt.TableName;

            return "dbo.TableType";
        }

        private static void AppendTvpInserts(StringBuilder sb, string localVar, object? tvpValue)
        {
            if (tvpValue is DataTable dt)
            {
                foreach (DataRow row in dt.Rows)
                {
                    if (row.RowState == DataRowState.Deleted)
                        continue;

                    var cells = new string[dt.Columns.Count];
                    for (int i = 0; i < dt.Columns.Count; i++)
                    {
                        cells[i] = FormatClrValue(row[i], isAnsi: false, SqlDbType.Variant);
                    }
                    sb.AppendLine($"insert into {localVar} values({string.Join(",", cells)})");
                }
                return;
            }

            IEnumerable<SqlDataRecord>? records = (IEnumerable<SqlDataRecord>?)(tvpValue as IReadOnlyCollection<SqlDataRecord>)
                ?? tvpValue as ICollection<SqlDataRecord>;
            if (records != null)
            {
                foreach (SqlDataRecord record in records)
                {
                    if (record is null)
                        continue;

                    var cells = new string[record.FieldCount];
                    for (int i = 0; i < record.FieldCount; i++)
                    {
                        SqlDbType colType = record.GetSqlMetaData(i).SqlDbType;
                        object? cellVal = record.IsDBNull(i) ? null : record.GetValue(i);
                        cells[i] = FormatClrValue(cellVal, IsAnsiType(colType), colType);
                    }
                    sb.AppendLine($"insert into {localVar} values({string.Join(",", cells)})");
                }
            }
        }

        private static (string EffectiveCommandText, List<ParameterSnapshot> Parameters) ExtractParameters(string commandText, object parameters, CommandType commandType)
        {
            string effectiveCommandText = commandText;
            var result = new List<ParameterSnapshot>();
            using (var dummyConn = new SqlConnection())
            using (var cmd = new SqlCommand(commandText, dummyConn) { CommandType = commandType })
            {
                try
                {
                    if (parameters is DynamicParameters dynParams)
                    {
                        dynParams.AddParameters(cmd);
                    }
                    else if (parameters is IDataParameter singleParam)
                    {
                        var copied = new SqlParameter
                        {
                            ParameterName = singleParam.ParameterName,
                            Value = singleParam.Value,
                            DbType = singleParam.DbType,
                            Direction = singleParam.Direction
                        };
                        if (singleParam is IDbDataParameter dbDataParam)
                        {
                            copied.Size = dbDataParam.Size;
                            copied.Precision = dbDataParam.Precision;
                            copied.Scale = dbDataParam.Scale;
                        }
                        if (singleParam is SqlParameter sqlParam)
                        {
                            copied.SqlDbType = sqlParam.SqlDbType;
                            copied.TypeName = sqlParam.TypeName;
                        }
                        cmd.Parameters.Add(copied);
                    }
                    else
                    {
                        new DynamicParameters(parameters).AddParameters(cmd);
                    }

                    if (!string.IsNullOrWhiteSpace(cmd.CommandText))
                    {
                        effectiveCommandText = cmd.CommandText;
                    }

                    foreach (SqlParameter p in cmd.Parameters)
                    {
                        result.Add(new ParameterSnapshot
                        {
                            Name = p.ParameterName,
                            SqlDbType = p.SqlDbType,
                            Direction = p.Direction,
                            Size = p.Size,
                            Precision = p.Precision,
                            Scale = p.Scale,
                            TypeName = p.TypeName,
                            Value = p.Value
                        });
                    }
                }
                catch
                {
                    effectiveCommandText = commandText;
                    result.Clear();
                }
                finally
                {
                    cmd.Parameters.Clear();
                }
            }
            return (effectiveCommandText, result);
        }

        private static string NormalizeParamName(string? name)
        {
            if (string.IsNullOrWhiteSpace(name))
                return "@p";
            return name.StartsWith("@", StringComparison.Ordinal) ? name : "@" + name;
        }

        private static string GetSqlType(ParameterSnapshot param)
        {
            switch (param.SqlDbType)
            {
                case SqlDbType.Int:
                    return "int";
                case SqlDbType.BigInt:
                    return "bigint";
                case SqlDbType.SmallInt:
                    return "smallint";
                case SqlDbType.TinyInt:
                    return "tinyint";
                case SqlDbType.Bit:
                    return "bit";
                case SqlDbType.Money:
                    return "money";
                case SqlDbType.SmallMoney:
                    return "smallmoney";
                case SqlDbType.Float:
                    return "float";
                case SqlDbType.Real:
                    return "real";
                case SqlDbType.Decimal:
                    if (param.Precision > 0)
                        return $"decimal({param.Precision},{param.Scale})";
                    if (param.Value is decimal dec)
                    {
                        var sd = new SqlDecimal(dec);
                        return $"decimal({sd.Precision},{sd.Scale})";
                    }
                    return "decimal(18,4)";
                case SqlDbType.DateTime:
                    return "datetime";
                case SqlDbType.DateTime2:
                    return "datetime2";
                case SqlDbType.SmallDateTime:
                    return "smalldatetime";
                case SqlDbType.Date:
                    return "date";
                case SqlDbType.Time:
                    return "time";
                case SqlDbType.DateTimeOffset:
                    return "datetimeoffset";
                case SqlDbType.UniqueIdentifier:
                    return "uniqueidentifier";
                case SqlDbType.Xml:
                    return "xml";
                case SqlDbType.Structured:
                    return !string.IsNullOrWhiteSpace(param.TypeName) ? param.TypeName : "readonly";
                case SqlDbType.NVarChar:
                    return param.Size > 0 && param.Size <= 4000 ? $"nvarchar({param.Size})" : "nvarchar(max)";
                case SqlDbType.VarChar:
                    return param.Size > 0 && param.Size <= 8000 ? $"varchar({param.Size})" : "varchar(max)";
                case SqlDbType.NChar:
                    return param.Size > 0 && param.Size <= 4000 ? $"nchar({param.Size})" : "nchar(1)";
                case SqlDbType.Char:
                    return param.Size > 0 && param.Size <= 8000 ? $"char({param.Size})" : "char(1)";
                case SqlDbType.VarBinary:
                    return param.Size > 0 && param.Size <= 8000 ? $"varbinary({param.Size})" : "varbinary(max)";
                case SqlDbType.Binary:
                    return param.Size > 0 && param.Size <= 8000 ? $"binary({param.Size})" : "binary(1)";
                case SqlDbType.Text:
                    return "text";
                case SqlDbType.NText:
                    return "ntext";
                default:
                    return "nvarchar(max)";
            }
        }

        private static string FormatValue(ParameterSnapshot param)
        {
            return FormatClrValue(param.Value, IsAnsiType(param.SqlDbType), param.SqlDbType);
        }

        private static bool IsAnsiType(SqlDbType sqlDbType)
        {
            return sqlDbType == SqlDbType.VarChar
                || sqlDbType == SqlDbType.Char
                || sqlDbType == SqlDbType.Text;
        }

        private static string FormatClrValue(object? value, bool isAnsi, SqlDbType sqlDbType)
        {
            if (value == null || value == DBNull.Value)
                return "NULL";

            if (value is string s)
            {
                string escaped = s.Replace("'", "''");
                return isAnsi ? $"'{escaped}'" : $"N'{escaped}'";
            }
            if (value is char c)
            {
                string escaped = c == '\'' ? "''" : c.ToString();
                return isAnsi ? $"'{escaped}'" : $"N'{escaped}'";
            }
            if (value is bool b)
                return b ? "1" : "0";
            if (value is DateTime dt)
            {
                if (sqlDbType == SqlDbType.Date)
                    return $"'{dt.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)}'";
                if (sqlDbType == SqlDbType.DateTime2)
                    return $"'{dt.ToString("yyyy-MM-dd HH:mm:ss.fffffff", CultureInfo.InvariantCulture)}'";
                return $"'{dt.ToString("yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture)}'";
            }
            if (value is DateTimeOffset dto)
                return $"'{dto.ToString("yyyy-MM-dd HH:mm:ss.fffffffzzz", CultureInfo.InvariantCulture)}'";
            if (value is DateOnly d)
                return $"'{d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)}'";
            if (value is TimeOnly t)
                return $"'{t.ToString("HH:mm:ss.fffffff", CultureInfo.InvariantCulture)}'";
            if (value is TimeSpan ts)
                return $"'{ts.ToString("c", CultureInfo.InvariantCulture)}'";
            if (value is Guid g)
                return $"'{g}'";
            if (value is byte[] bytes)
                return bytes.Length == 0 ? "0x" : "0x" + Convert.ToHexString(bytes);
            if (IsNumeric(value))
                return Convert.ToString(value, CultureInfo.InvariantCulture) ?? "NULL";
            if (value is Enum e)
                return Convert.ToInt64(e, CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture);

            return $"N'{(value.ToString() ?? string.Empty).Replace("'", "''")}'";
        }

        private static bool IsNumeric(object value)
        {
            return value is byte
                || value is sbyte
                || value is short
                || value is ushort
                || value is int
                || value is uint
                || value is long
                || value is ulong
                || value is float
                || value is double
                || value is decimal;
        }
    }
}