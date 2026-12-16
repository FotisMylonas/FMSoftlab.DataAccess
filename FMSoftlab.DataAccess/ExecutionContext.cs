using System.Data;

namespace FMSoftlab.DataAccess
{
    public enum TransactionMode
    {
        None = 0,
        Commit = 1,
        RollbackOnly = 2
    }

    public interface IExecutionContext
    {
        int CommandTimeout { get; set; }
        string ConnectionString { get; }
        IsolationLevel IsolationLevel { get; set; }
        bool LogServerMessages { get; set; }
        bool BeginTransaction { get; set; }
        TransactionMode TransactionMode { get; set; }
    }

    public class ExecutionContext : IExecutionContext
    {
        public string ConnectionString { get; set; }
        public int CommandTimeout { get; set; }
        public IsolationLevel IsolationLevel { get; set; }
        public bool LogServerMessages { get; set; }
        public TransactionMode TransactionMode { get; set; }
        public bool BeginTransaction
        {
            get => TransactionMode != TransactionMode.None;
            set => TransactionMode = value
                ? (TransactionMode == TransactionMode.RollbackOnly ? TransactionMode.RollbackOnly : TransactionMode.Commit)
                : TransactionMode.None;
        }

        public ExecutionContext(string connectionString, int commandTimeout, IsolationLevel isolationLevel, TransactionMode transactionMode)
        {
            CommandTimeout = commandTimeout;
            ConnectionString = connectionString;
            IsolationLevel = isolationLevel;
            TransactionMode = transactionMode;
        }

        public ExecutionContext(string connectionString, int commandTimeout, IsolationLevel isolationLevel, bool beginTransaction)
            : this(connectionString, commandTimeout, isolationLevel, beginTransaction ? TransactionMode.Commit : TransactionMode.None)
        {
        }

        public ExecutionContext(string connectionString, int commandTimeout, IsolationLevel isolationLevel)
            : this(connectionString, commandTimeout, isolationLevel, TransactionMode.Commit)
        {
        }

        public ExecutionContext(string connectionString)
            : this(connectionString, 30, IsolationLevel.ReadCommitted, TransactionMode.Commit)
        {
        }
    }
    public interface IExecutionContextFactory
    {
        IExecutionContext GetShortRunning();
        IExecutionContext TenSeconds();
        IExecutionContext ThirtySeconds();
        IExecutionContext OneMinute();
        IExecutionContext FiveMinutes();
        IExecutionContext TenMinutes();
        IExecutionContext OneHour();
        IExecutionContext TwoHours();
        IExecutionContext ThreeHours();
        IExecutionContext GetLongRunning();
        IExecutionContext GetForeverRunning();
    }

    public class ExecutionContextFactory : IExecutionContextFactory
    {
        private readonly string _connectionString;
        private readonly IsolationLevel _isolationLevel;
        private readonly int _shortRunning;
        private readonly int _longrunning;
        private readonly TransactionMode _transactionMode;
        private readonly bool _logServerMessages;

        public ExecutionContextFactory(
            string connectionString,
            IsolationLevel isolationLevel,
            int shortRunning,
            int longrunning,
            TransactionMode transactionMode = TransactionMode.Commit,
            bool logServerMessages = false)
        {
            _connectionString = connectionString;
            _isolationLevel = isolationLevel;
            _shortRunning = shortRunning;
            _longrunning = longrunning;
            _transactionMode = transactionMode;
            _logServerMessages = logServerMessages;
        }

        private IExecutionContext CreateContext(int commandTimeout)
        {
            return new ExecutionContext(_connectionString, commandTimeout, _isolationLevel, _transactionMode)
            {
                LogServerMessages = _logServerMessages
            };
        }

        public IExecutionContext GetShortRunning() => CreateContext(_shortRunning);
        public IExecutionContext TenSeconds() => CreateContext(10);
        public IExecutionContext ThirtySeconds() => CreateContext(30);
        public IExecutionContext OneMinute() => CreateContext(60);
        public IExecutionContext FiveMinutes() => CreateContext(300);
        public IExecutionContext TenMinutes() => CreateContext(600);
        public IExecutionContext OneHour() => CreateContext(3600);
        public IExecutionContext TwoHours() => CreateContext(7200);
        public IExecutionContext ThreeHours() => CreateContext(10800);
        public IExecutionContext GetLongRunning() => CreateContext(_longrunning);
        public IExecutionContext GetForeverRunning() => CreateContext(0);
    }

}
