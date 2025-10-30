using System.Data;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Linq;
using System.Collections.Generic;
using Microsoft.Data.SqlClient;
using Oracle.ManagedDataAccess.Client;
using Serilog;

namespace LiteETL;

internal class Program
{
    public static async Task<int> Main(string[] args)
    {
        // CLI
        if (args.Length == 0 || !args[0].Equals("run", StringComparison.OrdinalIgnoreCase))
        {
            PrintUsage();
            return 2;
        }
        string configPath = args.Length >= 2 ? args[1] : "";
        if (string.IsNullOrWhiteSpace(configPath) || !File.Exists(configPath))
        {
            Console.Error.WriteLine($"Config file not found: {configPath}");
            return 2;
        }

        var selectedJobs = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        bool dryRun = false;
        string? cliLogDir = null;

        for (int i = 2; i < args.Length; i++)
        {
            var a = args[i];
            if (a.Equals("--dry-run", StringComparison.OrdinalIgnoreCase)) { dryRun = true; }
            else if (a.Equals("--jobs", StringComparison.OrdinalIgnoreCase) && i + 1 < args.Length)
            {
                foreach (var j in args[++i].Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                    selectedJobs.Add(j);
            }
            else if (a.StartsWith("--logdir=", StringComparison.OrdinalIgnoreCase))
            {
                cliLogDir = a.Split('=', 2)[1];
            }
        }

        // Serilog (daily rolling, keep 90 files)
        var logDir = !string.IsNullOrWhiteSpace(cliLogDir) ? cliLogDir! : Path.Combine(AppContext.BaseDirectory, "logs");
        Directory.CreateDirectory(logDir);

        Log.Logger = new LoggerConfiguration()
            .MinimumLevel.Information()
            .Enrich.FromLogContext()
            .WriteTo.Console(outputTemplate: "[{Timestamp:HH:mm:ss} {Level:u3}] {Message:lj}{NewLine}{Exception}")
            .WriteTo.Async(a => a.File(
                path: Path.Combine(logDir, "LiteETL_.log"),
                rollingInterval: RollingInterval.Day,
                retainedFileCountLimit: 90,
                fileSizeLimitBytes: null,
                shared: true,
                flushToDiskInterval: TimeSpan.FromSeconds(2),
                outputTemplate: "{Timestamp:yyyy-MM-dd HH:mm:ss} [{Level:u3}] {Message:lj}{NewLine}{Exception}"
            ))
            .CreateLogger();

        try
        {
            // Load config
            LiteEtlConfig cfg;
            try
            {
                var json = await File.ReadAllTextAsync(configPath);
                cfg = JsonSerializer.Deserialize<LiteEtlConfig>(json, new JsonSerializerOptions
                {
                    PropertyNameCaseInsensitive = true,
                    ReadCommentHandling = JsonCommentHandling.Skip,
                    AllowTrailingCommas = true
                }) ?? throw new InvalidOperationException("Config deserialization failed");
            }
            catch (Exception ex)
            {
                Log.Error(ex, "Failed to load config file: {Path}", configPath);
                return 2;
            }

            if (cfg.Connections is null || cfg.Connections.Count == 0) { Log.Error("Connections is empty."); return 2; }
            if (cfg.Jobs is null || cfg.Jobs.Count == 0) { Log.Error("Jobs is empty."); return 2; }

            // Key: "DbType::Name"
            var connMap = cfg.Connections.ToDictionary(
                c => Key(c.DbType, c.Name),
                c => c.ConnectionString ?? "",
                StringComparer.OrdinalIgnoreCase
            );

            var jobs = (selectedJobs.Count == 0) ? cfg.Jobs : cfg.Jobs.Where(j => j.Name != null && selectedJobs.Contains(j.Name)).ToList();
            if (jobs.Count == 0) { Log.Warning("No jobs selected. Check --jobs option."); return 0; }

            Log.Information("Run config: file={File}, jobs={Count}, dryRun={Dry}, logDir={LogDir}", configPath, jobs.Count, dryRun, logDir);

            // Execute jobs
            foreach (var job in jobs)
            {
                var name = job.Name ?? "(unnamed)";
                var srcType = job.Source?.DbType ?? "";
                var srcName = job.Source?.Name ?? "";
                var dstType = job.Destination?.DbType ?? "";
                var dstName = job.Destination?.Name ?? "";

                if (!connMap.TryGetValue(Key(srcType, srcName), out var srcConnStr) || string.IsNullOrWhiteSpace(srcConnStr))
                    throw new InvalidOperationException($"Job {name}: Source (DbType={srcType}, Name={srcName}) missing");
                if (!connMap.TryGetValue(Key(dstType, dstName), out var dstConnStr) || string.IsNullOrWhiteSpace(dstConnStr))
                    throw new InvalidOperationException($"Job {name}: Destination (DbType={dstType}, Name={dstName}) missing");

                var query = job.Query ?? "";
                var insertSql = job.InsertSql ?? "";
                if (string.IsNullOrWhiteSpace(query) || string.IsNullOrWhiteSpace(insertSql))
                {
                    Log.Warning("Job {Name}: Query/InsertSql missing → skipped", name);
                    continue;
                }

                var destTable = job.DestinationTable;
                var truncate = job.TruncateBeforeLoad ?? false;
                var batchSize = job.BatchSize ?? 1000;
                var timeout = job.CommandTimeoutSeconds ?? 300;

                // Extract parameter names from InsertSql (@COL or :COL) → bare names
                var paramNames = ExtractParamNames(insertSql);

                Log.Information("=== Job start: {Name} | SRC=({SrcType}/{SrcName}) → DST=({DstType}/{DstName}) ===",
                    name, srcType, srcName, dstType, dstName);

                if (dryRun)
                {
                    Log.Information("DryRun ▶ Truncate={Trunc} Table={Table}", truncate, destTable);
                    Log.Information("DryRun ▶ Query: {Q}", Short(query));
                    Log.Information("DryRun ▶ InsertSql: {I}", Short(insertSql));
                    Log.Information("DryRun ▶ Params(from InsertSql): {P}", string.Join(", ", paramNames));
                    Log.Information("=== Job end: {Name} (DryRun) ===", name);
                    continue;
                }

                using var srcCon = await OpenDbAsync(srcType, srcConnStr);
                using var dstCon = await OpenDbAsync(dstType, dstConnStr);

                // Metrics (aggregate per job)
                int preCount = 0, postCount = 0;
                long preAffected = 0, postAffected = 0, insertTotal = 0;

                // Truncate & PreSql
                if (truncate && !string.IsNullOrWhiteSpace(destTable))
                    await TruncateAsync(dstCon, dstType, destTable, name);

                if (job.PreSql is { Count: > 0 })
                {
                    var (cnt, aff) = await ExecuteBatchAsync(dstCon, dstType, job.PreSql, timeout, name, "PreSql");
                    preCount += cnt; preAffected += aff;
                }

                // Read source
                using var reader = await ExecuteReaderAsync(srcCon, srcType, query);

                // Fast insert
                insertTotal += await InsertAllAsyncFast(dstCon, dstType, insertSql, reader, paramNames, batchSize, timeout, name);

                // PostSql
                if (job.PostSql is { Count: > 0 })
                {
                    var (cnt, aff) = await ExecuteBatchAsync(dstCon, dstType, job.PostSql, timeout, name, "PostSql");
                    postCount += cnt; postAffected += aff;
                }

                // One-line metric summary
                Log.Information("METRIC job={Job} pre={Pre} preAffected={PreAff} insert={Insert} post={Post} postAffected={PostAff}",
                    name, preCount, preAffected, insertTotal, postCount, postAffected);

                Log.Information("=== Job end: {Name} ===", name);
            }

            Log.Information("All jobs completed.");
            return 0;
        }
        catch (Exception ex)
        {
            Log.Error(ex, "Error occurred during execution.");
            return 1;
        }
        finally
        {
            Log.CloseAndFlush();
        }
    }

    // ---------- Helpers ----------

    private static void PrintUsage()
    {
        Console.WriteLine("LiteETL usage:");
        Console.WriteLine("  LiteETL run <config.json> [--jobs JobA,JobB] [--dry-run] [--logdir=C:\\ETL\\logs]");
    }

    private static string Key(string? dbType, string? name) => $"{dbType?.Trim() ?? ""}::{name?.Trim() ?? ""}";

    private static async Task<IDbConnection> OpenDbAsync(string dbType, string conn)
    {
        if (dbType.Equals("Oracle", StringComparison.OrdinalIgnoreCase))
        {
            var oc = new OracleConnection(conn);
            await oc.OpenAsync();
            return oc;
        }
        if (dbType.Equals("SqlServer", StringComparison.OrdinalIgnoreCase))
        {
            var sc = new SqlConnection(conn);
            await sc.OpenAsync();
            return sc;
        }
        throw new NotSupportedException($"DBType '{dbType}' not supported");
    }

    private static async Task<IDataReader> ExecuteReaderAsync(IDbConnection con, string dbType, string sql)
    {
        if (dbType.Equals("Oracle", StringComparison.OrdinalIgnoreCase))
        {
            var oc = (OracleConnection)con;
            var cmd = new OracleCommand(sql, oc) { InitialLONGFetchSize = -1, FetchSize = 1024 * 1024 };
            return await cmd.ExecuteReaderAsync(); // no SequentialAccess
        }
        if (dbType.Equals("SqlServer", StringComparison.OrdinalIgnoreCase))
        {
            var sc = (SqlConnection)con;
            var cmd = new SqlCommand(sql, sc);
            return await cmd.ExecuteReaderAsync(); // no SequentialAccess
        }
        throw new NotSupportedException($"ExecuteReader not supported for DBType '{dbType}'");
    }

    private static async Task<(int Count, long Affected)> ExecuteBatchAsync(
        IDbConnection con, string dbType, IEnumerable<string> sqls, int timeout, string jobName, string stage)
    {
        int stmtCount = 0;
        long affectedSum = 0;

        if (dbType.Equals("SqlServer", StringComparison.OrdinalIgnoreCase))
        {
            foreach (var sql in sqls.Where(s => !string.IsNullOrWhiteSpace(s)))
            {
                using var cmd = new SqlCommand(sql, (SqlConnection)con) { CommandTimeout = timeout };
                var affected = await cmd.ExecuteNonQueryAsync();
                affectedSum += affected;
                stmtCount++;
                Log.Information("Job {Name}: {Stage} executed: {Sql}", jobName, stage, Short(sql));
            }
            return (stmtCount, affectedSum);
        }

        if (dbType.Equals("Oracle", StringComparison.OrdinalIgnoreCase))
        {
            foreach (var sql in sqls.Where(s => !string.IsNullOrWhiteSpace(s)))
            {
                using var cmd = new OracleCommand(sql, (OracleConnection)con) { CommandTimeout = timeout };
                var affected = await cmd.ExecuteNonQueryAsync();
                affectedSum += affected;
                stmtCount++;
                Log.Information("Job {Name}: {Stage} executed (Oracle): {Sql}", jobName, stage, Short(sql));
            }
            return (stmtCount, affectedSum);
        }

        throw new NotSupportedException($"Batch execution not supported for DBType '{dbType}'");
    }

    private static async Task TruncateAsync(IDbConnection con, string dbType, string table, string jobName)
    {
        try
        {
            if (dbType.Equals("SqlServer", StringComparison.OrdinalIgnoreCase))
            {
                var cmdText = $"IF OBJECT_ID('{table}', 'U') IS NOT NULL TRUNCATE TABLE {table}";
                using var cmd = new SqlCommand(cmdText, (SqlConnection)con) { CommandTimeout = 60 };
                await cmd.ExecuteNonQueryAsync();
            }
            else if (dbType.Equals("Oracle", StringComparison.OrdinalIgnoreCase))
            {
                var cmdText = $"TRUNCATE TABLE {table}";
                using var cmd = new OracleCommand(cmdText, (OracleConnection)con) { CommandTimeout = 60 };
                await cmd.ExecuteNonQueryAsync();
            }
            else throw new NotSupportedException("TRUNCATE not supported for target DB");

            Log.Information("Job {Name}: TRUNCATE {Table} done", jobName, table);
        }
        catch (Exception ex)
        {
            Log.Warning(ex, "Job {Name}: TRUNCATE {Table} failed (ignored)", jobName, table);
        }
    }

    // Fast insert for SQL Server (OPENJSON) and Oracle (Array Binding)
    private static async Task<long> InsertAllAsyncFast(
        IDbConnection dstCon,
        string dstType,
        string insertSql,
        IDataReader reader,
        List<string> paramNames,
        int batchSize,
        int timeout,
        string jobName)
    {
        if (dstType.Equals("SqlServer", StringComparison.OrdinalIgnoreCase))
        {
            var sqlCon = (SqlConnection)dstCon;
            using var tx = sqlCon.BeginTransaction();
            try
            {
                // Parse INSERT head and column list
                var split = insertSql.Split("VALUES", 2, StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
                if (split.Length != 2) throw new InvalidOperationException("InsertSql format unexpected (cannot split VALUES).");
                var head = split[0].Trim(); // "INSERT INTO dbo.T (A,B,C)"

                var colListMatch = Regex.Match(head, @"\((?<cols>[^)]+)\)\s*$");
                if (!colListMatch.Success) throw new InvalidOperationException("Cannot find column list in InsertSql.");
                var targetCols = colListMatch.Groups["cols"].Value.Split(',', StringSplitOptions.TrimEntries).ToList();

                // WITH(...) from source reader types
                var withColumns = new List<string>();
                foreach (var p in paramNames)
                {
                    int ord = reader.GetOrdinal(p);
                    var t = reader.GetFieldType(ord);
                    var sqlType = MapToSqlOpenJsonType(t);
                    withColumns.Add($"[{p}] {sqlType} '$.{p}'");
                }

                string cmdText =
$@"{head}
SELECT {string.Join(", ", targetCols.Select(c => $"j.{c.Trim('[', ']')}"))}
FROM OPENJSON(@json)
WITH (
  {string.Join(",\n  ", withColumns)}
) AS j
OPTION (RECOMPILE);";

                using var cmd = new SqlCommand(cmdText, sqlCon, tx) { CommandTimeout = timeout };
                var pJson = cmd.Parameters.Add("@json", System.Data.SqlDbType.NVarChar, -1);

                long totalInserted = 0;
                int rowsInBatch = 0;
                int effectiveBatch = Math.Max(1000, batchSize);

                var rows = new List<Dictionary<string, object?>>(effectiveBatch);

                while (reader.Read())
                {
                    rowsInBatch++;
                    var obj = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
                    foreach (var p in paramNames)
                    {
                        var v = reader[p];
                        obj[p] = v is DBNull ? null : v;
                    }
                    rows.Add(obj);

                    if (rowsInBatch >= effectiveBatch)
                    {
                        pJson.Value = SerializeRowsToJson(rows);
                        var affected = await cmd.ExecuteNonQueryAsync();
                        totalInserted += affected;

                        rows.Clear();
                        rowsInBatch = 0;
                    }
                }

                if (rowsInBatch > 0)
                {
                    pJson.Value = SerializeRowsToJson(rows);
                    var affected = await cmd.ExecuteNonQueryAsync();
                    totalInserted += affected;
                }

                tx.Commit();
                return totalInserted;
            }
            catch
            {
                try { tx.Rollback(); } catch { /* ignore */ }
                throw;
            }
        }

        if (dstType.Equals("Oracle", StringComparison.OrdinalIgnoreCase))
        {
            var oc = (OracleConnection)dstCon;
            using var tx = oc.BeginTransaction();
            try
            {
                using var cmd = new OracleCommand(insertSql, oc)
                {
                    CommandTimeout = timeout,
                    Transaction = tx,
                    BindByName = true
                };

                // Source column metadata
                var colInfo = new Dictionary<string, (int Ord, Type Type, OracleDbType Odt)>(StringComparer.OrdinalIgnoreCase);
                foreach (var p in paramNames)
                {
                    var ord = reader.GetOrdinal(p);
                    var t = reader.GetFieldType(ord);
                    var odt = MapToOracleDbType(t);
                    colInfo[p] = (ord, t, odt);
                }

                // Parameters
                var paramDict = new Dictionary<string, OracleParameter>(StringComparer.OrdinalIgnoreCase);
                foreach (var p in paramNames)
                {
                    var odt = colInfo[p].Odt;
                    var op = new OracleParameter(p, odt) { Value = Array.Empty<object?>() };
                    cmd.Parameters.Add(op);
                    paramDict[p] = op;
                }

                // Buffers
                var buffers = paramNames.ToDictionary(n => n, _ => new List<object?>(batchSize), StringComparer.OrdinalIgnoreCase);

                long totalInserted = 0;
                int rowsInBatch = 0;

                while (reader.Read())
                {
                    foreach (var p in paramNames)
                    {
                        var (ord, t, odt) = colInfo[p];
                        object? v = reader.IsDBNull(ord) ? null : reader.GetValue(ord);
                        v = NormalizeForOracle(v, t, odt);
                        buffers[p].Add(v);
                    }

                    rowsInBatch++;

                    if (rowsInBatch >= batchSize)
                    {
                        cmd.ArrayBindCount = rowsInBatch;
                        foreach (var p in paramNames)
                            paramDict[p].Value = buffers[p].ToArray();

                        var affected = await cmd.ExecuteNonQueryAsync();
                        totalInserted += affected;

                        foreach (var p in paramNames) buffers[p].Clear();
                        rowsInBatch = 0;
                    }
                }

                if (rowsInBatch > 0)
                {
                    cmd.ArrayBindCount = rowsInBatch;
                    foreach (var p in paramNames)
                        paramDict[p].Value = buffers[p].ToArray();

                    var affected = await cmd.ExecuteNonQueryAsync();
                    totalInserted += affected;
                }

                tx.Commit();
                return totalInserted;
            }
            catch
            {
                try { tx.Rollback(); } catch { /* ignore */ }
                throw;
            }
        }

        throw new NotSupportedException("Insert target DB not supported");
    }

    // ---------- Utility mapping & helpers ----------

    private static List<string> ExtractParamNames(string insertSql)
    {
        // capture @NAME or :NAME → return distinct in order
        var matches = Regex.Matches(insertSql, @"[@:](?<n>[A-Za-z0-9_]+)");
        var names = new LinkedHashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (Match m in matches)
            if (m.Success) names.Add(m.Groups["n"].Value);
        return names.ToList();
    }

    private static string MapToSqlOpenJsonType(Type t)
    {
        t = Nullable.GetUnderlyingType(t) ?? t;
        if (t == typeof(string)) return "nvarchar(max)";
        if (t == typeof(DateTime)) return "datetime2(7)";
        if (t == typeof(bool)) return "bit";
        if (t == typeof(byte)) return "tinyint";
        if (t == typeof(short)) return "smallint";
        if (t == typeof(int)) return "int";
        if (t == typeof(long)) return "bigint";
        if (t == typeof(float)) return "real";
        if (t == typeof(double)) return "float";
        if (t == typeof(decimal)) return "decimal(38, 10)";
        if (t == typeof(byte[])) return "varbinary(max)";
        return "nvarchar(max)";
    }

    private static string SerializeRowsToJson(List<Dictionary<string, object?>> rows)
    {
        var opts = new JsonSerializerOptions
        {
            WriteIndented = false,
            Converters = { new System.Text.Json.Serialization.JsonStringEnumConverter() }
        };
        return JsonSerializer.Serialize(rows, opts);
    }

    private static OracleDbType MapToOracleDbType(Type t)
    {
        t = Nullable.GetUnderlyingType(t) ?? t;
        if (t == typeof(string)) return OracleDbType.Varchar2;
        if (t == typeof(DateTime)) return OracleDbType.Date;
        if (t == typeof(int)) return OracleDbType.Int32;
        if (t == typeof(long)) return OracleDbType.Int64;
        if (t == typeof(short)) return OracleDbType.Int16;
        if (t == typeof(decimal)) return OracleDbType.Decimal;
        if (t == typeof(double)) return OracleDbType.Double;
        if (t == typeof(float)) return OracleDbType.Single;
        if (t == typeof(bool)) return OracleDbType.Byte;
        if (t == typeof(byte[])) return OracleDbType.Blob;
        return OracleDbType.Varchar2;
    }

    private static object? NormalizeForOracle(object? v, Type srcType, OracleDbType targetOdt)
    {
        if (v is null) return null;

        if (targetOdt is OracleDbType.Date or OracleDbType.TimeStamp or OracleDbType.TimeStampLTZ or OracleDbType.TimeStampTZ)
        {
            if (v is DateTime) return v;
            if (v is string s && DateTime.TryParse(s, out var dt2)) return dt2;
        }
        if (targetOdt == OracleDbType.Decimal && v is string ns && decimal.TryParse(ns, out var dec)) return dec;

        return v;
    }

    private static string Short(string sql) => sql.Length <= 120 ? sql : sql[..117] + "...";
}

// ---------- Config types ----------

internal record LiteEtlConfig
{
    public List<ConnItem> Connections { get; set; } = new();
    public List<JobItem> Jobs { get; set; } = new();
}

internal record ConnItem
{
    public string? Name { get; set; }
    public string? DbType { get; set; }        // "Oracle" | "SqlServer"
    public string? ConnectionString { get; set; }
}

internal record JobItem
{
    public string? Name { get; set; }
    public EndPoint? Source { get; set; }
    public EndPoint? Destination { get; set; }
    public string? Query { get; set; }
    public string? InsertSql { get; set; }
    public string? DestinationTable { get; set; }
    public bool? TruncateBeforeLoad { get; set; }
    public int? BatchSize { get; set; }
    public int? CommandTimeoutSeconds { get; set; }
    public List<string>? PreSql { get; set; }
    public List<string>? PostSql { get; set; }
}

internal record EndPoint
{
    public string? DbType { get; set; }
    public string? Name { get; set; }
}

// order-preserving set
internal sealed class LinkedHashSet<T> : IEnumerable<T>
{
    private readonly HashSet<T> _set;
    private readonly List<T> _list;
    public LinkedHashSet(IEqualityComparer<T>? cmp = null) { _set = new(cmp); _list = new(); }
    public bool Add(T item) { if (_set.Add(item)) { _list.Add(item); return true; } return false; }
    public IEnumerator<T> GetEnumerator() => _list.GetEnumerator();
    System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
}
