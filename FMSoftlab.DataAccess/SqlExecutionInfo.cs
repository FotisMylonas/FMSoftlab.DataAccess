using System.Data;

namespace FMSoftlab.DataAccess
{
    public class SqlExecutionInfo
    {
        public string? Sql { get; set; }
        public CommandType CommandType { get; set; }
        public object? Parameters { get; set; }
        public SqlExecutionInfo()
        {

        }
    }
}