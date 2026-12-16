using System;
using System.IO;

namespace FMSoftlab.DataAccess.Tests
{
    internal static class TestConfig
    {
        private const string DefaultConnectionString =
            @"Server=FMSOFTLAB\S1SQLEXPRESS;Database=tempdb;Trusted_Connection=True;TrustServerCertificate=True";

        public static string ConnectionString { get; } =
            Environment.GetEnvironmentVariable("FMSOFTLAB_TEST_SQL_CONNECTION") is { Length: > 0 } envConn
                ? envConn
                : DefaultConnectionString;

        public static string LogFilePath { get; } =
            Path.Combine(Path.GetTempPath(), "FMSoftlab.DataAccess.Tests", "dataaccess.log");
    }
}
