 use anyhow::{anyhow, Result};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use clap::{Parser, Subcommand};
use colored::*;
use comfy_table::{Table, Cell, Attribute};
use dfx_core::{DfxEngine, QueryOutput, OutputFormat, ExecuteOptions};
use dfx_core::catalog::FileSystemCatalogExt;  // Import trait for filesystem operations
use futures::StreamExt;
use indicatif::{ProgressBar, ProgressStyle};
use rustyline::DefaultEditor;
use std::time::Instant;

#[derive(Parser)]
#[command(name = "dfx")]
#[command(about = "DFX - DataFusion eXtended", long_about = None)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Execute a SQL query
    Query {
        /// SQL query to execute
        sql: String,

        /// Parquet file to query (can be specified multiple times)
        #[arg(short, long)]
        file: Vec<String>,

        /// Table name for the file(s)
        #[arg(short = 't', long, default_value = "data")]
        table: String,

        /// Output format (arrow, json, or table)
        #[arg(short, long, default_value = "table")]
        output: String,

        /// Maximum rows to display (for table output)
        #[arg(short = 'n', long, default_value = "100")]
        limit: usize,
    },

    /// Start interactive REPL
    Repl {
        /// Preload Parquet files
        #[arg(short, long)]
        file: Vec<String>,
    },

    /// Show schema for a Parquet file
    Schema {
        /// Path to Parquet file
        file: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Query {
            sql,
            file,
            table,
            output,
            limit,
        } => {
            execute_query(sql, file, table, output, limit).await?;
        }
        Commands::Repl { file } => {
            run_repl(file).await?;
        }
        Commands::Schema { file } => {
            show_schema(file).await?;
        }
    }

    Ok(())
}

async fn execute_query(
    sql: String,
    files: Vec<String>,
    table_name: String,
    output_format: String,
    limit: usize,
) -> Result<()> {
    let engine = DfxEngine::new()?;

    // Register files if provided
    if !files.is_empty() {
        register_files(&engine, &files, &table_name).await?;
    }

    // Set output format
    let options = ExecuteOptions {
        preferred_format: match output_format.as_str() {
            "json" => Some(OutputFormat::Json),
            "arrow" | "table" => Some(OutputFormat::Arrow),
            "stream" => Some(OutputFormat::Streaming),
            _ => None,
        },
        ..Default::default()
    };

    // Execute query
    let start = Instant::now();
    let result = engine.execute_sql(&sql, options).await?;
    
    // Display results based on output type
    match result {
        QueryOutput::Batches { schema, batches, stats } => {
            let elapsed = start.elapsed();
            
            match output_format.as_str() {
                "json" => {
                    print_json(&batches, &schema)?;
                }
                "arrow" => {
                    print_arrow(&batches, &schema)?;
                }
                _ => {
                    print_table(&batches, &schema, limit)?;
                }
            }
            
            // Print statistics
            eprintln!();
            eprintln!(
                "{}",
                format!(
                    "Query executed in {:.2}s ({} rows)",
                    elapsed.as_secs_f64(),
                    stats.rows_produced.unwrap_or(0)
                )
                .green()
            );
        }
        QueryOutput::Stream { schema, mut stream, stats } => {
            eprintln!("{}", "Streaming results...".yellow());
            
            let pb = ProgressBar::new_spinner();
            pb.set_style(
                ProgressStyle::default_spinner()
                    .template("{spinner} {msg} [{elapsed}]")?
                    .tick_chars("⠁⠂⠄⡀⢀⠠⠐⠈ "),
            );
            
            let mut row_count = 0;
            let mut batch_count = 0;
            
            while let Some(batch_result) = stream.next().await {
                let batch = batch_result?;
                row_count += batch.num_rows();
                batch_count += 1;
                
                pb.set_message(format!("Processed {} batches, {} rows", batch_count, row_count));
                
                // For streaming, just show first batch as preview
                if batch_count == 1 {
                    eprintln!("\n{}", "Preview of streaming results:".cyan());
                    print_table(&[batch], &schema, 10)?;
                }
            }
            
            pb.finish_with_message(format!("Streamed {} rows in {} batches", row_count, batch_count));
        }
        QueryOutput::Json { response } => {
            println!("{}", serde_json::to_string_pretty(&response)?);
        }
    }

    Ok(())
}

async fn run_repl(preload_files: Vec<String>) -> Result<()> {
    use datafusion::prelude::*;
    let engine = DfxEngine::new()?;
    let mut rl = DefaultEditor::new()?;

    // ASCII art banner
    println!("{}", r#"
    ╔══════════════════════════════════════╗
    ║           DFX Interactive REPL       ║
    ║      DataFusion eXtended Engine      ║
    ╚══════════════════════════════════════╝
    "#.cyan());

    println!("\n{}", "Commands:".yellow());
    println!("  {}  - Load a Parquet file", "LOAD <path> AS <table>".green());
    println!("  {}  - Load a CSV file", "LOAD CSV <path> AS <table>".green());
    println!("  {}  - Load all Parquet files in directory", "LOAD DIR <path> AS <table>".green());
    println!("  {}             - List available tables", "SHOW TABLES".green());
    println!("  {}    - Show schema for a table", "DESCRIBE <table>".green());
    println!("  {}                   - Execute SQL query", "<SQL>".green());
    println!("  {}                      - Exit REPL", "exit | quit | \\q".green());
    println!();

    // Preload files if provided
    for (i, file) in preload_files.iter().enumerate() {
        let table_name = format!("table{}", i + 1);
        engine.context().register_parquet(&table_name, file, ParquetReadOptions::default()).await?;
        println!("{} Loaded {} as {}", "✓".green(), file, table_name.cyan());
    }

    let prompt = format!("{} ", "dfx>".blue().bold());

    loop {
        match rl.readline(&prompt) {
            Ok(line) => {
                let line = line.trim();

                if line.is_empty() {
                    continue;
                }

                // Check for exit commands
                if matches!(line.to_lowercase().as_str(), "exit" | "quit" | "\\q") {
                    println!("{}", "Goodbye!".green());
                    break;
                }

                // Add to history
                rl.add_history_entry(line)?;

                // Process command
                if let Err(e) = process_repl_command(&engine, line).await {
                    eprintln!("{} {}", "Error:".red(), e);
                }
            }
            Err(rustyline::error::ReadlineError::Interrupted) => {
                println!("{}", "^C".yellow());
                continue;
            }
            Err(rustyline::error::ReadlineError::Eof) => {
                println!("{}", "^D".yellow());
                break;
            }
            Err(err) => {
                eprintln!("{} {}", "Error:".red(), err);
                break;
            }
        }
    }

    Ok(())
}

async fn process_repl_command(engine: &DfxEngine, input: &str) -> Result<()> {
    let input_upper = input.to_uppercase();

    // Handle LOAD commands
    if input_upper.starts_with("LOAD ") {
        return handle_load_command(engine, input).await;
    }

    // Handle SHOW TABLES
    if input_upper == "SHOW TABLES" {
        let tables = engine.list_tables()?;
        if tables.is_empty() {
            println!("{}", "No tables found".yellow());
        } else {
            println!("\n{}", "Tables:".cyan());
            for table in tables {
                println!("  • {}", table.green());
            }
        }
        return Ok(());
    }

    // Handle DESCRIBE
    if input_upper.starts_with("DESCRIBE ") {
        let table_name = input[9..].trim();
        let schema = engine.get_table_schema(table_name).await?;
        print_schema(&schema);
        return Ok(());
    }

    // Execute as SQL
    let start = Instant::now();
    let result = engine.execute_sql(input, ExecuteOptions::default()).await?;

    match result {
        QueryOutput::Batches { schema, batches, stats } => {
            print_table(&batches, &schema, 100)?;
            
            let elapsed = start.elapsed();
            println!(
                "\n{}",
                format!(
                    "{} rows in {:.3}s",
                    stats.rows_produced.unwrap_or(0),
                    elapsed.as_secs_f64()
                )
                .green()
            );
        }
        QueryOutput::Stream { .. } => {
            println!("{}", "Streaming results not supported in REPL. Use materialized query.".yellow());
        }
        QueryOutput::Json { response } => {
            println!("{}", serde_json::to_string_pretty(&response)?);
        }
    }

    Ok(())
}

async fn handle_load_command(engine: &DfxEngine, input: &str) -> Result<()> {
    use datafusion::prelude::*;
    let parts: Vec<&str> = input.split_whitespace().collect();
    
    if parts.len() < 4 {
        return Err(anyhow!("Invalid LOAD syntax. Use: LOAD [CSV|DIR] <path> AS <table>"));
    }

    let (file_type, path, table_name) = if parts[1].to_uppercase() == "CSV" {
        if parts.len() < 5 || parts[3].to_uppercase() != "AS" {
            return Err(anyhow!("Invalid syntax. Use: LOAD CSV <path> AS <table>"));
        }
        ("CSV", parts[2], parts[4])
    } else if parts[1].to_uppercase() == "DIR" {
        if parts.len() < 5 || parts[3].to_uppercase() != "AS" {
            return Err(anyhow!("Invalid syntax. Use: LOAD DIR <path> AS <table>"));
        }
        ("DIR", parts[2], parts[4])
    } else {
        if parts[2].to_uppercase() != "AS" {
            return Err(anyhow!("Invalid syntax. Use: LOAD <path> AS <table>"));
        }
        ("PARQUET", parts[1], parts[3])
    };

    let pb = ProgressBar::new_spinner();
    pb.set_message(format!("Loading {}...", path));
    pb.enable_steady_tick(std::time::Duration::from_millis(100));

    let result = match file_type {
        "CSV" => engine.context().register_csv(table_name, path, CsvReadOptions::default()).await
            .map_err(|e| anyhow!("Failed to register CSV: {}", e)),
        "DIR" => engine.context().register_parquet_directory(table_name, path).await,
        _ => engine.context().register_parquet(table_name, path, ParquetReadOptions::default()).await
            .map_err(|e| anyhow!("Failed to register Parquet: {}", e)),
    };

    pb.finish_and_clear();

    match result {
        Ok(_) => {
            println!("{} Loaded {} as {}", "✓".green(), path, table_name.cyan());
        }
        Err(e) => {
            return Err(e);
        }
    }

    Ok(())
}

async fn register_files(engine: &DfxEngine, files: &[String], table_name: &str) -> Result<()> {
    use datafusion::prelude::*;
    let ctx = engine.context();
    
    if files.len() == 1 {
        let file = &files[0];
        if file.ends_with(".csv") {
            ctx.register_csv(table_name, file, CsvReadOptions::default()).await?;
        } else {
            ctx.register_parquet(table_name, file, ParquetReadOptions::default()).await?;
        }
    } else {
        // Multiple files - register each with a unique name
        for (i, file) in files.iter().enumerate() {
            let name = if i == 0 {
                table_name.to_string()
            } else {
                format!("{}_{}", table_name, i)
            };
            ctx.register_parquet(&name, file, ParquetReadOptions::default()).await?;
        }
    }
    Ok(())
}

async fn show_schema(file: String) -> Result<()> {
    use datafusion::prelude::*;
    let engine = DfxEngine::new()?;
    engine.context().register_parquet("temp", &file, ParquetReadOptions::default()).await?;
    let schema = engine.get_table_schema("temp").await?;
    
    println!("\n{}", format!("Schema for {}", file).cyan().bold());
    print_schema(&schema);
    
    Ok(())
}

fn print_schema(schema: &SchemaRef) {
    let mut table = Table::new();
    table.set_header(vec!["Column", "Type", "Nullable"]);
    
    for field in schema.fields() {
        table.add_row(vec![
            Cell::new(field.name()),
            Cell::new(format!("{:?}", field.data_type())),
            Cell::new(if field.is_nullable() { "YES" } else { "NO" }),
        ]);
    }
    
    println!("{}", table);
}

fn print_table(batches: &[RecordBatch], schema: &SchemaRef, limit: usize) -> Result<()> {
    if batches.is_empty() {
        println!("{}", "No results".yellow());
        return Ok(());
    }

    let mut table = Table::new();
    
    // Set header
    let headers: Vec<Cell> = schema
        .fields()
        .iter()
        .map(|f| Cell::new(f.name()).add_attribute(Attribute::Bold))
        .collect();
    table.set_header(headers);

    // Add rows
    let mut row_count = 0;
    for batch in batches {
        for row_idx in 0..batch.num_rows() {
            if row_count >= limit {
                println!("\n{}", format!("... showing first {} rows", limit).yellow());
                break;
            }

            let mut row = Vec::new();
            for col_idx in 0..batch.num_columns() {
                let column = batch.column(col_idx);
                let value = format_arrow_value(column, row_idx);
                row.push(Cell::new(value));
            }
            table.add_row(row);
            row_count += 1;
        }
    }

    println!("{}", table);
    Ok(())
}

fn print_arrow(batches: &[RecordBatch], _schema: &SchemaRef) -> Result<()> {
    for batch in batches {
        println!("{:?}", batch);
    }
    Ok(())
}

fn print_json(batches: &[RecordBatch], schema: &SchemaRef) -> Result<()> {
    let mut rows = Vec::new();
    
    for batch in batches {
        for row_idx in 0..batch.num_rows() {
            let mut row_obj = serde_json::Map::new();
            
            for (col_idx, field) in schema.fields().iter().enumerate() {
                let column = batch.column(col_idx);
                let value = format_arrow_value(column, row_idx);
                row_obj.insert(field.name().clone(), serde_json::Value::String(value));
            }
            
            rows.push(serde_json::Value::Object(row_obj));
        }
    }
    
    println!("{}", serde_json::to_string_pretty(&rows)?);
    Ok(())
}

fn format_arrow_value(array: &dyn arrow::array::Array, row: usize) -> String {
    use arrow::array::*;
    
    if array.is_null(row) {
        return "NULL".to_string();
    }

    // Handle different array types
    if let Some(arr) = array.as_any().downcast_ref::<Int32Array>() {
        arr.value(row).to_string()
    } else if let Some(arr) = array.as_any().downcast_ref::<Int64Array>() {
        arr.value(row).to_string()
    } else if let Some(arr) = array.as_any().downcast_ref::<Float32Array>() {
        format!("{:.2}", arr.value(row))
    } else if let Some(arr) = array.as_any().downcast_ref::<Float64Array>() {
        format!("{:.2}", arr.value(row))
    } else if let Some(arr) = array.as_any().downcast_ref::<StringArray>() {
        arr.value(row).to_string()
    } else if let Some(arr) = array.as_any().downcast_ref::<BooleanArray>() {
        arr.value(row).to_string()
    } else {
        format!("{:?}", array)
    }
}