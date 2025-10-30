# LiteETL

LiteETL is a lightweight, configuration-driven ETL (Extract–Transform–Load) utility designed for reliable and efficient data movement between Oracle and SQL Server databases.  
It focuses on simplicity, portability, and ease of automation, without requiring complex frameworks or external schedulers.

---

## 1. Concept

LiteETL was created for small to medium-scale enterprise data exchange tasks, such as:

- Synchronizing master tables between Oracle and SQL Server  
- Incremental or periodic data transfer for reporting databases  
- Running pre/post maintenance SQL scripts during data refresh jobs  
- Simple batch automation via Windows Task Scheduler or cron

Key design principles:

- No code changes needed — all configurations live in a JSON file  
- Cross-DB support — works for Oracle ↔ SQL Server in all 4 directions  
- Human-readable logs — daily rolling log files via Serilog (retains 90 days)  
- Transaction-safe inserts — optimized mechanisms per DB type  
- Metrics summary per job — one-line log metrics for easy aggregation  

---

## 2. Architecture Overview

```
+-------------------+
|  jobs.json        |   ← Configuration file
+-------------------+
          |
          v
+-------------------+       +-------------------+
|  Source Database  |       |  Target Database  |
| (Oracle or MSSQL) | ----> | (Oracle or MSSQL) |
+-------------------+       +-------------------+
          |
          v
+-------------------+
| LiteETL Executable|
| (C# .NET 8)       |
+-------------------+
          |
          v
+-------------------+
| Serilog Log Files |
| (Daily rolling)   |
+-------------------+
```

---

## 3. Key Features

| Feature | Description |
|----------|-------------|
| Cross-DB support | Oracle → SQL Server, SQL Server → Oracle, Oracle → Oracle, SQL Server → SQL Server |
| Pre/Post SQL | Optional SQL statements to run before and after load (cleanup, archive, etc.) |
| Truncate mode | Optionally clear the target table before inserting new data |
| Fast inserts | Optimized per DB type: Oracle Array Binding / SQL Server OPENJSON |
| Safe transactions | Each batch runs in its own transaction scope |
| Simple metrics | Logs total row counts and execution statistics per job |
| Fully asynchronous | Uses async I/O for stable and non-blocking performance |
| No dependencies | Runs as a single standalone executable (.NET self-contained) |

---

## 4. Configuration File (`jobs.json`)

### Structure

```json
{
  "Connections": [
    {
      "Name": "ORA_PROD",
      "DbType": "Oracle",
      "ConnectionString": "User Id=USER;Password=PWD;Data Source=ORCL;"
    },
    {
      "Name": "MSSQL_DEV",
      "DbType": "SqlServer",
      "ConnectionString": "Server=.;Database=TestDB;Trusted_Connection=True;"
    }
  ],
  "Jobs": [
    {
      "Name": "EMP_Insert",
      "Source": { "DbType": "Oracle", "Name": "ORA_PROD" },
      "Destination": { "DbType": "SqlServer", "Name": "MSSQL_DEV" },
      "Query": "SELECT EMPNO, ENAME, SAL, HIREDATE FROM EMP WHERE ROWNUM <= 1000",
      "InsertSql": "INSERT INTO dbo.EMP (EMPNO, ENAME, SAL, HIREDATE) VALUES (@EMPNO, @ENAME, @SAL, @HIREDATE)",
      "DestinationTable": "dbo.EMP",
      "TruncateBeforeLoad": true,
      "BatchSize": 500,
      "CommandTimeoutSeconds": 300,
      "PreSql": [
        "DELETE FROM dbo.EMP_LOG WHERE RUN_DT < GETDATE()-90"
      ],
      "PostSql": [
        ";WITH cte AS (SELECT *, ROW_NUMBER() OVER (ORDER BY HIREDATE DESC) rn FROM dbo.EMP) DELETE FROM cte WHERE rn > 15000"
      ]
    }
  ]
}
```

### Notes
- `PreSql` and `PostSql` are optional arrays of SQL statements.
- `BatchSize` controls insert chunk size (Oracle uses array binding, SQL Server uses JSON batching).
- Parameter names in `InsertSql` must match column aliases in the `Query` output.
- Each connection is reusable across multiple jobs.

---

## 5. Execution

### Command

```
LiteETL run jobs.json [--jobs Job1,Job2] [--dry-run] [--logdir=C:\Logs]
```

### Options

| Option | Description |
|---------|-------------|
| `--jobs Job1,Job2` | Run only the specified jobs (by name) |
| `--dry-run` | Display SQLs without executing them |
| `--logdir=PATH` | Override default log directory (./logs) |

### Example

```
LiteETL run jobs.json --jobs EMP_Insert,DEPT_Insert
```

---

## 6. Logging and Metrics

- Logs are stored under `logs/LiteETL_YYYYMMDD.log`
- One log file per day, retained for 90 days
- Console and file outputs share the same format

### Example Log Output

```
2025-10-30 11:05:41 [INF] === Job start: EMP_Insert | SRC=(Oracle/ORA_PROD) → DST=(SqlServer/MSSQL_DEV) ===
2025-10-30 11:05:41 [INF] Job EMP_Insert: PreSql executed: DELETE FROM dbo.EMP_LOG WHERE RUN_DT < GETDATE()-90
2025-10-30 11:05:42 [INF] Job EMP_Insert: TRUNCATE dbo.EMP done
2025-10-30 11:05:45 [INF] METRIC job=EMP_Insert pre=1 preAffected=100 insert=1000 post=1 postAffected=100
2025-10-30 11:05:45 [INF] === Job end: EMP_Insert ===
```

### Metric Format
```
METRIC job=<name> pre=<count> preAffected=<rows> insert=<rows> post=<count> postAffected=<rows>
```

This allows easy aggregation and time-based analysis from log parsers (Splunk, Grafana Loki, etc.).

---

## 7. Scheduling Example

Windows Task Scheduler example:

```
"C:\LiteETL\LiteETL.exe" run "C:\LiteETL\jobs.json"
```

Trigger it daily or hourly depending on job frequency.

---

## 8. Build and Dependencies

**Environment**
- .NET 8 SDK or newer  
- Microsoft.Data.SqlClient  
- Oracle.ManagedDataAccess.Core  
- Serilog (Console + File sinks)

**Build**
```
dotnet publish -c Release -r win-x64 --self-contained true
```

The result is a single executable (no installation required).

---

## 9. Version History

| Version | Date | Description |
|----------|------|-------------|
| 1.0.0 | 2025-10-30 | Initial release |
| 1.1.0 | 2025-11-xx | Metrics refactor, Serilog integration, one-line job summary |
| 1.2.0 | Planned | CSV/Excel export, email notifications, REST API trigger |

---

## 10. License (MIT)
MIT License

Copyright (c) 2025 LiteETL Contributors

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
