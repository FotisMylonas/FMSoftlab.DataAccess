# FMSoftlab.DataAccess

A lightweight, async-first SQL Server data access library built on top of **Dapper** (`2.1.100`), **Microsoft.Data.SqlClient** (`8.0.0`), and **Microsoft.Extensions.Logging**, targeting **.NET 11.0**.

It wraps Dapper with structured connection and transaction lifecycle management, O(1)-memory `IAsyncEnumerable<T>` row streaming, `CancellationToken` propagation, SQL Server `InfoMessage` logging, and SQL Server Profiler–style T-SQL reconstruction for diagnostics.

---

## What This Library Offers

- **Automatic or Explicit Transaction Management**: Let `SqlExecution` manage its own connection and transaction per call, or share an explicit `SingleTransactionManager` across multiple statements.
- **Flexible `TransactionMode` (`None`, `Commit`, `RollbackOnly`)**: Run non-transactional reads (`None`) with zero transaction overhead, standard read/write transactions (`Commit`), or defensive rollback-only sessions (`RollbackOnly`) where a transaction begins and always rolls back (never commits), protecting against accidental writes.
- **O(1)-Memory Streaming (`QueryUnbufferedAsync`)**: Streams millions of rows one row at a time via `IAsyncEnumerable<T>` (backed by Dapper's `QueryUnbufferedAsync`) with safe reader disposal before transaction commit/rollback—even on early `break`, cancellation, or exceptions.
- **Lazy, Reusable `SqlExecution`**: Constructing `SqlExecution` allocates no connections or transactions upfront; each execution acquires and disposes its own manager cleanly, making instances safe to reuse sequentially or concurrently.
- **Full Async & `CancellationToken` Support**: Async connection open/close, async transaction begin/commit/rollback, `IAsyncDisposable` across `SqlConnectionProvider` and `SingleTransactionManager`, and `CancellationToken` support on every execution and streaming method.
- **Safe Error Handling & Cleanup**: Rollbacks on zombied/completed server transactions or during `Dispose` / `DisposeAsync` never mask the original `SqlException` or throw out of disposal blocks.
- **Credential-Safe Diagnostics & SQL Profiler T-SQL Reconstruction**: Trace logs emit `DataSource` and `Database` (never raw connection strings/passwords), `InfoMessage` logs server messages safely by severity, and `SqlHelperUtils.BuildFinalQuery` reconstructs authentic SQL Server Profiler `exec sp_executesql ...` / `exec <proc> ...` statements at `Trace` level or on error.

---

## Installation & Namespace Note

```powershell
dotnet add package FMSoftlab.DataAccess
```

> **Tip (`ExecutionContext` name collision):** Because `FMSoftlab.DataAccess.ExecutionContext` shares its short name with `System.Threading.ExecutionContext`, alias it in files that import `System.Threading` or rely on implicit usings:
> ```csharp
> using ExecutionContext = FMSoftlab.DataAccess.ExecutionContext;
> ```

---

## Classes & Interfaces

| Type | Role |
| :--- | :--- |
| `IExecutionContext` / `ExecutionContext` / `TransactionMode` | Holds connection string, command timeout, isolation level, `LogServerMessages`, `TransactionMode` (`None`, `Commit`, `RollbackOnly`), and `BeginTransaction` settings. |
| `IExecutionContextFactory` / `ExecutionContextFactory` | Creates `IExecutionContext` instances with standardized command timeout presets (`10s` up to `3h` and `0` for unlimited). |
| `ISqlConnectionProvider` / `SqlConnectionProvider` | Manages `SqlConnection` open/reopen/close/disposal (`IDisposable` & `IAsyncDisposable`), `InfoMessage` logging, and transaction creation. |
| `ISingleTransactionManager` / `SingleTransactionManager` | Manages a single transaction (`BeginTransaction`/`Async`, `Commit`/`Async`, `Rollback`/`Async`), `Execute`, `ExecuteStream<T>`, and safe disposal. |
| `SqlExecution` | High-level facade over Dapper (`Execute`, `Query`, `FirstOrDefault`, `QueryUnbufferedAsync`, `QueryMultiple`, `ExecuteScalar`). |
| `SqlHelperUtils` | Static utility (`BuildFinalQuery`) that reconstructs SQL Server Profiler T-SQL (`exec sp_executesql` / `exec <proc>`) for logging and diagnostics. |
| `SqlExecutionInfo` | Simple command descriptor DTO (`Sql`, `CommandType`, `Parameters`). |

### Detailed Reference

#### `IExecutionContext`, `ExecutionContext` & `TransactionMode`
- **`TransactionMode` enum:**
  - `TransactionMode.None` — opens the connection without starting a transaction (recommended for high-throughput `SELECT`s and million-row `QueryUnbufferedAsync` streams).
  - `TransactionMode.Commit` — starts a transaction and commits on success, or rolls back on failure/early break (default).
  - `TransactionMode.RollbackOnly` — starts a transaction and **always** rolls back at the end (even on success), logging at `Trace` level rather than `Warning`, and throwing `InvalidOperationException` if `Commit()`/`CommitAsync()` is called explicitly. *(Note: On SQL Server, DML locks still run until rollback and non-transactional side effects such as `IDENTITY` increments or table variables are not rolled back; pair with a `db_datareader` SQL login when strict read-only enforcement is required.)*
- **Properties:**
  - `string ConnectionString { get; set; }`
  - `int CommandTimeout { get; set; }` (seconds; `0` = no timeout)
  - `IsolationLevel IsolationLevel { get; set; }`
  - `bool LogServerMessages { get; set; }` (subscribes to `SqlConnection.InfoMessage` when `true`)
  - `TransactionMode TransactionMode { get; set; }`
  - `bool BeginTransaction { get; set; }` (synchronized with `TransactionMode`: `true` when `Commit`/`RollbackOnly`, `false` when `None`)
- **Constructors:**
  - `ExecutionContext(string connectionString)` — defaults to `CommandTimeout = 30`, `IsolationLevel.ReadCommitted`, `TransactionMode.Commit`.
  - `ExecutionContext(string connectionString, int commandTimeout, IsolationLevel isolationLevel)` — defaults to `TransactionMode.Commit`.
  - `ExecutionContext(string connectionString, int commandTimeout, IsolationLevel isolationLevel, bool beginTransaction)`
  - `ExecutionContext(string connectionString, int commandTimeout, IsolationLevel isolationLevel, TransactionMode transactionMode)`

#### `IExecutionContextFactory` & `ExecutionContextFactory`
- **Constructor:** `ExecutionContextFactory(string connectionString, IsolationLevel isolationLevel, int shortRunning, int longrunning, TransactionMode transactionMode = TransactionMode.Commit, bool logServerMessages = false)`
- **Methods:** `GetShortRunning()`, `TenSeconds()`, `ThirtySeconds()`, `OneMinute()`, `FiveMinutes()`, `TenMinutes()`, `OneHour()`, `TwoHours()`, `ThreeHours()`, `GetLongRunning()`, `GetForeverRunning()` (`CommandTimeout = 0`).

#### `ISqlConnectionProvider` & `SqlConnectionProvider`
- Implements `IDisposable` and `IAsyncDisposable`.
- **Constructors:**
  - `SqlConnectionProvider(IExecutionContext executionContext, ILogger log)` — creates and **owns** a new `SqlConnection`.
  - `SqlConnectionProvider(string connectionString, ILogger log)` — creates and **owns** a new `SqlConnection` via default `ExecutionContext`.
  - `SqlConnectionProvider(SqlConnection sqlConnection, bool logServerMessages, ILogger log)` — wraps an **externally owned** `SqlConnection` (never closes or disposes it, and cleanly unsubscribes `InfoMessage` on `Dispose`/`DisposeAsync`).
- **Members:** `Connection`, `Open()`, `OpenAsync(CancellationToken = default)`, `Close()`, `CloseAsync()`, `BeginTransaction(IsolationLevel)`, `BeginTransactionAsync(IsolationLevel, CancellationToken = default)`, `Dispose()`, `DisposeAsync()`.
- Automatically recovers from `ConnectionState.Broken` by closing and reopening.

#### `ISingleTransactionManager` & `SingleTransactionManager`
- Implements `IDisposable` and `IAsyncDisposable`.
- **Constructors:**
  - `SingleTransactionManager(IExecutionContext executionContext, ILogger log)` — creates and owns its `SqlConnectionProvider`.
  - `SingleTransactionManager(ISqlConnectionProvider connectionProvider, IExecutionContext executionContext, ILogger log)` — uses an externally provided `ISqlConnectionProvider` without disposing it.
- **Members:** `BeginTransaction()`, `BeginTransactionAsync(CancellationToken = default)`, `Commit()`, `CommitAsync(CancellationToken = default)`, `Rollback()`, `RollbackAsync(CancellationToken = default)`, `Execute(...)`, `ExecuteStream<T>(...)`, `Dispose()`, `DisposeAsync()`.

#### `SqlExecution`
- **Constructors (Owned lifecycle — creates and disposes a fresh `SingleTransactionManager` per call):**
  - `SqlExecution(IExecutionContext executionContext, string sql, object parameters, CommandType commandType, ILogger log)`
  - `SqlExecution(IExecutionContext executionContext, string sql, object parameters, ILogger log)` *(defaults to `CommandType.StoredProcedure`)*
- **Constructors (Shared/External transaction lifecycle — does NOT commit, rollback, or dispose the provided manager):**
  - `SqlExecution(IExecutionContext executionContext, ISingleTransactionManager singleTransactionManager, string sql, object parameters, CommandType commandType, ILogger log)`
  - `SqlExecution(IExecutionContext executionContext, ISingleTransactionManager singleTransactionManager, string sql, object parameters, ILogger log)` *(defaults to `CommandType.StoredProcedure`)*
- **Methods:**
  - `Task Execute(CancellationToken cancellationToken = default)`
  - `Task<IEnumerable<T>> Query<T>(CancellationToken cancellationToken = default)`
  - `Task<IEnumerable<dynamic>> Query(CancellationToken cancellationToken = default)`
  - `Task<T> FirstOrDefault<T>(CancellationToken cancellationToken = default)`
  - `IAsyncEnumerable<T> QueryUnbufferedAsync<T>(CancellationToken cancellationToken = default)`
  - `IAsyncEnumerable<dynamic> QueryUnbufferedAsync(CancellationToken cancellationToken = default)`
  - `Task QueryMultiple(Func<SqlMapper.GridReader, Task> action, CancellationToken cancellationToken = default)`
  - `Task<T> ExecuteScalar<T>(CancellationToken cancellationToken = default)`
  - `Task<object> ExecuteScalar(CancellationToken cancellationToken = default)`

#### `SqlHelperUtils`
- `BuildFinalQuery(string commandText, object parameters)` (defaults to `CommandType.Text`)
- `BuildFinalQuery(string commandText, object parameters, CommandType commandType)`
- Uses Dapper parameter extraction (zero private reflection) with culture-invariant formatting to produce runnable SQL Server Profiler T-SQL (`exec sp_executesql ...` for parameterized text, `exec <proc> ...` for stored procedures, including `declare`/`set`/`select` for `Output`, `InputOutput`, and `ReturnValue` parameters).

#### `SqlExecutionInfo`
- Descriptor class containing `string Sql { get; set; }`, `CommandType CommandType { get; set; }`, and `object Parameters { get; set; }`.

---

## Usage Examples

### 1. Creating `ExecutionContext` & Using `ExecutionContextFactory`

```csharp
using System.Data;
using FMSoftlab.DataAccess;
using ExecutionContext = FMSoftlab.DataAccess.ExecutionContext;

// Default: 30s timeout, ReadCommitted, TransactionMode.Commit (BeginTransaction = true)
var defaultContext = new ExecutionContext(connectionString);

// Non-transactional context (zero transaction overhead; recommended for SELECTs / million-row streaming)
var noTxContext = new ExecutionContext(
    connectionString,
    commandTimeout: 60,
    isolationLevel: IsolationLevel.ReadCommitted,
    transactionMode: TransactionMode.None);

// Defensive rollback-only context (starts a transaction and ALWAYS rolls back, undoing accidental DML)
var rollbackOnlyContext = new ExecutionContext(
    connectionString,
    commandTimeout: 60,
    isolationLevel: IsolationLevel.ReadCommitted,
    transactionMode: TransactionMode.RollbackOnly);

// Using ExecutionContextFactory presets (optionally specifying TransactionMode)
IExecutionContextFactory factory = new ExecutionContextFactory(
    connectionString,
    IsolationLevel.ReadCommitted,
    shortRunning: 15,
    longrunning: 600,
    transactionMode: TransactionMode.None);

IExecutionContext quickCtx = factory.GetShortRunning();   // 15s
IExecutionContext reportCtx = factory.FiveMinutes();      // 300s
IExecutionContext etlCtx = factory.GetForeverRunning();   // 0 (unlimited)
```

---

### 2. Executing Non-Query Commands (`Execute`)

```csharp
var context = new ExecutionContext(connectionString);
var parameters = new { OrderId = 42, Status = "Shipped" };

var exec = new SqlExecution(
    context,
    "UPDATE dbo.Orders SET Status = @Status WHERE OrderId = @OrderId;",
    parameters,
    CommandType.Text,
    logger);

await exec.Execute();
```

---

### 3. Querying Rows (`Query`, `FirstOrDefault`, `ExecuteScalar`)

```csharp
var readContext = new ExecutionContext(connectionString) { BeginTransaction = false };

// Strongly typed list
IEnumerable<OrderDto> orders = await new SqlExecution(
    readContext,
    "SELECT OrderId, Status FROM dbo.Orders WHERE CustomerId = @CustomerId;",
    new { CustomerId = 7 },
    CommandType.Text,
    logger).Query<OrderDto>();

// Dynamic rows
IEnumerable<dynamic> dynamicRows = await new SqlExecution(
    readContext,
    "SELECT TOP 10 OrderId, Status FROM dbo.Orders;",
    null,
    CommandType.Text,
    logger).Query();

// Single row (uses Dapper QueryFirstOrDefaultAsync directly without buffering multiple rows)
OrderDto firstOrder = await new SqlExecution(
    readContext,
    "SELECT TOP 1 OrderId, Status FROM dbo.Orders WHERE OrderId = @OrderId;",
    new { OrderId = 42 },
    CommandType.Text,
    logger).FirstOrDefault<OrderDto>();

// Single scalar value (generic or object)
int count = await new SqlExecution(
    readContext,
    "SELECT COUNT(*) FROM dbo.Orders;",
    null,
    CommandType.Text,
    logger).ExecuteScalar<int>();

object rawScalar = await new SqlExecution(
    readContext,
    "SELECT SYSDATETIME();",
    null,
    CommandType.Text,
    logger).ExecuteScalar();
```

---

### 4. Streaming Millions of Rows with O(1) Memory (`QueryUnbufferedAsync`)

Use `QueryUnbufferedAsync<T>` (or non-generic `QueryUnbufferedAsync()`) to stream rows one at a time directly from SQL Server without buffering the entire result set in memory. Set `BeginTransaction = false` for large read-only queries so no transaction is held open while streaming.

```csharp
var streamContext = new ExecutionContext(connectionString) { BeginTransaction = false };

var execution = new SqlExecution(
    streamContext,
    "SELECT Id, Payload FROM dbo.LargeAuditLog ORDER BY Id;",
    null,
    CommandType.Text,
    logger);

await foreach (AuditRow row in execution.QueryUnbufferedAsync<AuditRow>(cancellationToken))
{
    await ProcessRowAsync(row, cancellationToken);

    // Breaking early cleanly closes the underlying SqlDataReader,
    // rolls back (if a transaction was started), and returns the connection to the pool.
    if (ShouldStop(row))
        break;
}

// Dynamic streaming overload
await foreach (dynamic row in execution.QueryUnbufferedAsync(cancellationToken))
{
    Console.WriteLine(row.Id);
}
```

---

### 5. Reading Multiple Result Sets (`QueryMultiple`)

```csharp
var context = new ExecutionContext(connectionString) { BeginTransaction = false };

var execution = new SqlExecution(
    context,
    @"SELECT Id, Name FROM dbo.Customers WHERE Id = @Id;
      SELECT OrderId, Total FROM dbo.Orders WHERE CustomerId = @Id;",
    new { Id = 7 },
    CommandType.Text,
    logger);

CustomerDto customer = null;
List<OrderDto> orders = null;

await execution.QueryMultiple(async reader =>
{
    customer = await reader.ReadSingleOrDefaultAsync<CustomerDto>();
    orders = (await reader.ReadAsync<OrderDto>()).ToList();
});
```

---

### 6. Calling Stored Procedures (`Input`, `Output`, and `ReturnValue`)

The 4-argument `SqlExecution` constructor defaults to `CommandType.StoredProcedure`:

```csharp
var context = new ExecutionContext(connectionString);
var dyn = new DynamicParameters();
dyn.Add("InVal", 14);
dyn.Add("OutVal", dbType: DbType.Int32, direction: ParameterDirection.Output);
dyn.Add("RetVal", dbType: DbType.Int32, direction: ParameterDirection.ReturnValue);

// Defaults to CommandType.StoredProcedure
var spExec = new SqlExecution(context, "dbo.usp_CalculateOrder", dyn, logger);

OrderSummary row = await spExec.FirstOrDefault<OrderSummary>();
int outVal = dyn.Get<int>("OutVal");
int returnCode = dyn.Get<int>("RetVal");
```

---

### 7. Explicit Multi-Statement Transactions (`SingleTransactionManager`)

Share a `SingleTransactionManager` across multiple `SqlExecution` calls to run them atomically inside a single transaction. If you dispose the manager without calling `CommitAsync()` / `Commit()`, any uncommitted work is automatically rolled back.

```csharp
var context = new ExecutionContext(connectionString, 30, IsolationLevel.ReadCommitted);

await using ISqlConnectionProvider connectionProvider = new SqlConnectionProvider(context, logger);
await using SingleTransactionManager txManager = new SingleTransactionManager(connectionProvider, context, logger);

await txManager.BeginTransactionAsync(cancellationToken);
try
{
    await new SqlExecution(
        context,
        txManager,
        "INSERT INTO dbo.Accounts(Id, Balance) VALUES (@Id, @Balance);",
        new { Id = 1, Balance = 100m },
        CommandType.Text,
        logger).Execute(cancellationToken);

    await new SqlExecution(
        context,
        txManager,
        "UPDATE dbo.Accounts SET Balance = Balance - @Amount WHERE Id = @FromId;",
        new { Amount = 25m, FromId = 1 },
        CommandType.Text,
        logger).Execute(cancellationToken);

    decimal updatedBalance = await new SqlExecution(
        context,
        txManager,
        "SELECT Balance FROM dbo.Accounts WHERE Id = @Id;",
        new { Id = 1 },
        CommandType.Text,
        logger).ExecuteScalar<decimal>(cancellationToken);

    await txManager.CommitAsync(cancellationToken);
}
catch
{
    await txManager.RollbackAsync(CancellationToken.None);
    throw;
}
```

---

### 8. Wrapping an Externally Owned `SqlConnection`

When integrating with EF Core, an existing ADO.NET connection, or custom pooling, wrap the `SqlConnection` without transferring ownership. `Dispose` / `DisposeAsync` unsubscribes `InfoMessage` handlers without closing the external connection.

```csharp
await using var existingConnection = new SqlConnection(connectionString);
await existingConnection.OpenAsync(cancellationToken);

await using var provider = new SqlConnectionProvider(existingConnection, logServerMessages: true, logger);
await using var txManager = new SingleTransactionManager(provider, new ExecutionContext(connectionString), logger);

await txManager.BeginTransactionAsync(cancellationToken);

int result = await new SqlExecution(
    new ExecutionContext(connectionString),
    txManager,
    "SELECT 1;",
    null,
    CommandType.Text,
    logger).ExecuteScalar<int>(cancellationToken);

await txManager.CommitAsync(cancellationToken);
// existingConnection remains open until its own `await using` exits
```

---

### 9. Reusing a Single `SqlExecution` Instance

Because `SqlExecution` acquires and disposes its owned `SingleTransactionManager` per call, the same instance can be called repeatedly or concurrently:

```csharp
var context = new ExecutionContext(connectionString) { BeginTransaction = false };
var execution = new SqlExecution(
    context,
    "SELECT @Id AS Id;",
    new { Id = 123 },
    CommandType.Text,
    logger);

// Sequential reuse across different methods
int a = await execution.ExecuteScalar<int>();
int b = await execution.FirstOrDefault<int>();

// Concurrent reuse
int[] parallelResults = await Task.WhenAll(
    Enumerable.Range(0, 10).Select(_ => execution.ExecuteScalar<int>()));
```

---

### 10. Canceling In-Flight Queries (`CancellationToken`)

Every async and streaming method on `SqlExecution` accepts a `CancellationToken`. If canceled while an owned transaction is active, the transaction is safely rolled back using `CancellationToken.None`.

```csharp
using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));

var context = new ExecutionContext(connectionString);
var execution = new SqlExecution(
    context,
    "WAITFOR DELAY '00:00:10'; SELECT 1;",
    null,
    CommandType.Text,
    logger);

try
{
    int value = await execution.ExecuteScalar<int>(cts.Token);
}
catch (OperationCanceledException)
{
    // Command canceled before completion
}
catch (SqlException ex) when (cts.IsCancellationRequested)
{
    // SqlClient may surface mid-execution cancellation as a SqlException
}
```

---

### 11. Server Message Logging & SQL Profiler Query Reconstruction

Enable `LogServerMessages` to forward SQL Server `PRINT` / `RAISERROR` messages to `ILogger` (`LogDebug` for severity `<= 10`, `LogError` for severity `> 10`), and use `SqlHelperUtils.BuildFinalQuery` directly if you want the exact T-SQL a SQL Profiler trace would show:

```csharp
// 1. Forward PRINT / server messages to ILogger
var context = new ExecutionContext(connectionString)
{
    LogServerMessages = true,
    BeginTransaction = false
};
await new SqlExecution(context, "PRINT N'Processing complete';", null, CommandType.Text, logger).Execute();

// 2. Reconstruct SQL Server Profiler T-SQL manually
var dyn = new DynamicParameters();
dyn.Add("Name", new DbString { Value = "abc", IsAnsi = true, Length = 20 });
dyn.Add("Total", dbType: DbType.Int32, direction: ParameterDirection.Output);

string profilerSql = SqlHelperUtils.BuildFinalQuery("dbo.GetOrder", dyn, CommandType.StoredProcedure);
/*
declare @p1 int
set @p1=NULL
exec dbo.GetOrder @Name='abc',@Total=@p1 output
select @p1
*/
```

---

## Running the Test Suite

The integration tests in `FMSoftlab.DataAccess.Tests` default to `Server=FMSOFTLAB\S1SQLEXPRESS;Database=tempdb;Trusted_Connection=True;TrustServerCertificate=True`. You can override the target SQL Server via the `FMSOFTLAB_TEST_SQL_CONNECTION` environment variable:

```powershell
$env:FMSOFTLAB_TEST_SQL_CONNECTION = "Server=localhost;Database=tempdb;Trusted_Connection=True;TrustServerCertificate=True"
dotnet test FMSoftlab.DataAccess.Tests/FMSoftlab.DataAccess.Tests.csproj
```
