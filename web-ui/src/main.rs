use actix_files::Files;
use actix_multipart::Multipart;
use actix_web::{web, App, Error, HttpResponse, HttpServer, Responder};
use futures_util::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::Path;
use std::process::Command;
use uuid::Uuid;
use chrono::{DateTime, Utc, Duration, NaiveDateTime, Datelike, Timelike};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::RowAccessor;
use std::collections::HashMap;
use std::fs::File;

#[derive(Serialize, Deserialize)]
struct UploadResponse {
    success: bool,
    message: String,
    file_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct ProcessingResponse {
    success: bool,
    message: String,
    rows_processed: Option<usize>,
}

#[derive(Serialize, Deserialize)]
struct PowerUsageData {
    datetime: String,
    power_kw: f32,
}

#[derive(Serialize, Deserialize)]
struct PowerUsageResponse {
    success: bool,
    data: Vec<PowerUsageData>,
    aggregation: String,
    total_points: usize,
}

#[derive(Serialize, Deserialize)]
struct DataRangeRequest {
    start_date: Option<String>,
    end_date: Option<String>,
    aggregation: Option<String>, // "30min", "1hour", "3hour", "6hour", "1day", "7day", "1month"
}

async fn index() -> impl Responder {
    actix_files::NamedFile::open_async("web-ui/static/index.html").await
}

async fn visualization() -> impl Responder {
    actix_files::NamedFile::open_async("web-ui/static/visualization.html").await
}

async fn upload_file(mut payload: Multipart) -> Result<HttpResponse, Error> {
    let mut file_id = None;
    
    while let Ok(Some(mut field)) = payload.try_next().await {
        let content_disposition = field.content_disposition();
        
        if let Some(filename) = content_disposition.get_filename() {
            // Generate unique file ID
            let id = Uuid::new_v4().to_string();
            file_id = Some(id.clone());
            
            // Create data directory structure if it doesn't exist
            let data_dir = Path::new("data");
            let unprocessed_dir = data_dir.join("1.unprocessed");
            let archived_dir = data_dir.join("2.archived");
            
            if !data_dir.exists() {
                std::fs::create_dir_all(data_dir)?;
            }
            if !unprocessed_dir.exists() {
                std::fs::create_dir_all(&unprocessed_dir)?;
            }
            if !archived_dir.exists() {
                std::fs::create_dir_all(&archived_dir)?;
            }
            
            // Save file to unprocessed directory
            let filepath = unprocessed_dir.join(format!("{}_{}", id, filename));
            let mut file = std::fs::File::create(&filepath)?;
            
            while let Some(chunk) = field.next().await {
                let data = chunk?;
                file.write_all(&data)?;
            }
            
            println!("File uploaded: {}", filepath.display());
        }
    }
    
    let response = UploadResponse {
        success: true,
        message: "File uploaded successfully".to_string(),
        file_id,
    };
    
    Ok(HttpResponse::Ok().json(response))
}

async fn process_files() -> Result<HttpResponse, Error> {
    // Run the Python ETL script
    let output = Command::new("uv")
        .arg("run")
        .arg("--no-dev")
        .arg("--locked")
        .arg("etl")
        .current_dir(".") // Run from workspace project root
        .output();
    
    match output {
        Ok(output) => {
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            
            if output.status.success() {
                // Try to extract number of rows processed from output
                let rows_processed = extract_rows_processed(&stdout);
                
                let response = ProcessingResponse {
                    success: true,
                    message: format!("Processing completed successfully\n\nOutput:\n{}", stdout),
                    rows_processed,
                };
                
                Ok(HttpResponse::Ok().json(response))
            } else {
                let response = ProcessingResponse {
                    success: false,
                    message: format!("Processing failed\n\nError:\n{}\n\nOutput:\n{}", stderr, stdout),
                    rows_processed: None,
                };
                
                Ok(HttpResponse::InternalServerError().json(response))
            }
        }
        Err(e) => {
            let response = ProcessingResponse {
                success: false,
                message: format!("Failed to run ETL script: {}", e),
                rows_processed: None,
            };
            
            Ok(HttpResponse::InternalServerError().json(response))
        }
    }
}

fn extract_rows_processed(output: &str) -> Option<usize> {
    // Look for patterns like "Transformed into X normalized rows" or "Database updated with X total rows"
    for line in output.lines() {
        if let Some(pos) = line.find("Transformed into") {
            if let Some(end_pos) = line[pos..].find("normalized rows") {
                let num_str = &line[pos + 16..pos + end_pos].trim();
                if let Ok(num) = num_str.parse::<usize>() {
                    return Some(num);
                }
            }
        }
        if let Some(pos) = line.find("Database updated with") {
            if let Some(end_pos) = line[pos..].find("total rows") {
                let num_str = &line[pos + 21..pos + end_pos].trim();
                if let Ok(num) = num_str.parse::<usize>() {
                    return Some(num);
                }
            }
        }
    }
    None
}

async fn get_status() -> Result<HttpResponse, Error> {
    let unprocessed_dir = Path::new("data/1.unprocessed");
    let archived_dir = Path::new("data/2.archived");
    let database_file = Path::new("data/power_usage_database.parquet");
    
    let unprocessed_count = if unprocessed_dir.exists() {
        std::fs::read_dir(unprocessed_dir)
            .map(|entries| entries.count())
            .unwrap_or(0)
    } else {
        0
    };
    
    let archived_count = if archived_dir.exists() {
        std::fs::read_dir(archived_dir)
            .map(|entries| entries.count())
            .unwrap_or(0)
    } else {
        0
    };
    
    let database_exists = database_file.exists();
    
    #[derive(Serialize)]
    struct StatusResponse {
        unprocessed_files: usize,
        archived_files: usize,
        database_exists: bool,
    }
    
    let response = StatusResponse {
        unprocessed_files: unprocessed_count,
        archived_files: archived_count,
        database_exists,
    };
    
    Ok(HttpResponse::Ok().json(response))
}

fn aggregate_data(data: Vec<(DateTime<Utc>, f32)>, aggregation: &str) -> Vec<(DateTime<Utc>, f32)> {
    if aggregation == "30min" {
        return data;
    }
    
    let mut buckets: HashMap<String, Vec<f32>> = HashMap::new();
    
    for (datetime, power) in data {
        let bucket_key = match aggregation {
            "1hour" => datetime.format("%Y-%m-%dT%H:00:00Z").to_string(),
            "3hour" => {
                let hour = datetime.hour();
                let bucket_hour = (hour / 3) * 3;
                datetime.format(&format!("%Y-%m-%dT{:02}:00:00Z", bucket_hour)).to_string()
            }
            "6hour" => {
                let hour = datetime.hour();
                let bucket_hour = (hour / 6) * 6;
                datetime.format(&format!("%Y-%m-%dT{:02}:00:00Z", bucket_hour)).to_string()
            }
            "1day" => datetime.format("%Y-%m-%dT00:00:00Z").to_string(),
            "7day" => {
                let week_start = datetime - Duration::days(datetime.weekday().num_days_from_monday() as i64);
                week_start.format("%Y-%m-%dT00:00:00Z").to_string()
            }
            "1month" => datetime.format("%Y-%m-01T00:00:00Z").to_string(),
            _ => datetime.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        };
        
        buckets.entry(bucket_key).or_insert_with(Vec::new).push(power);
    }
    
    let mut aggregated = Vec::new();
    for (bucket_key, powers) in buckets {
        if let Ok(datetime) = DateTime::parse_from_rfc3339(&bucket_key) {
            let avg_power = powers.iter().sum::<f32>() / powers.len() as f32;
            aggregated.push((datetime.with_timezone(&Utc), avg_power));
        }
    }
    
    aggregated.sort_by_key(|(dt, _)| *dt);
    aggregated
}

async fn get_power_usage_data(request: web::Json<DataRangeRequest>) -> Result<HttpResponse, Error> {
    let database_path = "data/power_usage_database.parquet";
    
    if !Path::new(database_path).exists() {
        let response = PowerUsageResponse {
            success: false,
            data: vec![],
            aggregation: "none".to_string(),
            total_points: 0,
        };
        return Ok(HttpResponse::NotFound().json(response));
    }
    
    // Read the Parquet file
    let file = File::open(database_path).map_err(|e| {
        actix_web::error::ErrorInternalServerError(format!("Failed to open parquet file: {}", e))
    })?;
    
    let reader = SerializedFileReader::new(file).map_err(|e| {
        actix_web::error::ErrorInternalServerError(format!("Failed to read parquet file: {}", e))
    })?;
    
    let mut data = Vec::new();
    
    // Read all rows from the parquet file
    let mut row_count = 0;
    for row in reader {
        let row = row.map_err(|e| {
            actix_web::error::ErrorInternalServerError(format!("Failed to read row: {}", e))
        })?;
        
        row_count += 1;
        
        // Extract datetime and power values from the row
        if let (Ok(datetime_str), Ok(power)) = (row.get_string(0), row.get_double(1)) {
            println!("Row {}: datetime='{}', power={}", row_count, datetime_str, power);
            if let Ok(datetime) = DateTime::parse_from_rfc3339(&datetime_str) {
                data.push((datetime.with_timezone(&Utc), power as f32));
            } else {
                println!("Failed to parse datetime: '{}'", datetime_str);
            }
        } else {
            println!("Failed to extract values from row {}", row_count);
        }
    }
    
    println!("Total rows read: {}, valid data points: {}", row_count, data.len());
    
    // Apply date filters if provided
    if let Some(start_date) = &request.start_date {
        if let Ok(start_dt) = DateTime::parse_from_rfc3339(start_date) {
            data.retain(|(dt, _)| *dt >= start_dt.with_timezone(&Utc));
        }
    }
    
    if let Some(end_date) = &request.end_date {
        if let Ok(end_dt) = DateTime::parse_from_rfc3339(end_date) {
            data.retain(|(dt, _)| *dt <= end_dt.with_timezone(&Utc));
        }
    }
    
    // Sort by datetime
    data.sort_by_key(|(dt, _)| *dt);
    
    // Apply aggregation
    let aggregation = request.aggregation.as_deref().unwrap_or("30min");
    let aggregated_data = aggregate_data(data, aggregation);
    
    // Convert to response format
    let response_data: Vec<PowerUsageData> = aggregated_data
        .into_iter()
        .map(|(datetime, power_kw)| PowerUsageData {
            datetime: datetime.to_rfc3339(),
            power_kw,
        })
        .collect();
    
    let total_points = response_data.len();
    let response = PowerUsageResponse {
        success: true,
        data: response_data,
        aggregation: aggregation.to_string(),
        total_points,
    };
    
    Ok(HttpResponse::Ok().json(response))
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    // Initialize logging
    tracing_subscriber::fmt::init();
    
    println!("Starting Power Usage Tracking Web UI on http://localhost:8080");
    
    HttpServer::new(|| {
        App::new()
            .service(Files::new("/static", "web-ui/static").show_files_listing())
            .route("/", web::get().to(index))
            .route("/visualization", web::get().to(visualization))
            .route("/upload", web::post().to(upload_file))
            .route("/process", web::post().to(process_files))
            .route("/status", web::get().to(get_status))
            .route("/api/power-usage", web::post().to(get_power_usage_data))
    })
    .bind("127.0.0.1:8080")?
    .run()
    .await
} 