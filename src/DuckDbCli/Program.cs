using DuckDB.NET.Data;

class Program
{
    static void Main(string[] args)
    {
        if (args.Length < 1)
        {
            Console.WriteLine("Usage: DuckDbCli <date> <id>");
            Console.WriteLine("Example: DuckDbCli 2025-09-20 123e4567-e89b-12d3-a456-426614174000 ");
            return;
        }

        string date = args[0];
        string? id = args.Length > 1 ? args[1] : null;
        string warehousePath = "iceberg_warehouse";
        // Build absolute path to the Iceberg table
        string tablePath = Path.GetFullPath(Path.Combine(Directory.GetCurrentDirectory(), warehousePath, "payments"));

        using (var conn = new DuckDBConnection("DataSource=:memory:"))
        {
            conn.Open();
            // Register the Iceberg table with absolute path and gzip metadata compression
            string createTableSql = $"CREATE TABLE payments AS SELECT * FROM iceberg_scan('{tablePath}', metadata_compression_codec='gzip');";
            using (var cmd = new DuckDBCommand(createTableSql, conn))
            {
                cmd.ExecuteNonQuery();
            }
            // Query with predicates
            string query = "SELECT * FROM payments WHERE date = ?";
            if (id != null)
            {
                query += " AND id = ?";
            }
            using (var cmd = new DuckDBCommand(query, conn))
            {
                var paramDate = cmd.CreateParameter();
                paramDate.Value = date;
                cmd.Parameters.Add(paramDate);
                if (id != null)
                {
                    var paramId = cmd.CreateParameter();
                    paramId.Value = id;
                    cmd.Parameters.Add(paramId);
                }
                using (var reader = cmd.ExecuteReader())
                {
                    while (reader.Read())
                    {
                        Console.WriteLine("Record found:");
                        for (int i = 0; i < reader.FieldCount; i++)
                        {
                            Console.WriteLine($"{reader.GetName(i)}: {reader.GetValue(i)}");
                        }
                    }
                }
            }
        }
    }
}
