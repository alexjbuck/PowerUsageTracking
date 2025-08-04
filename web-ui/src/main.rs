use actix_files::Files;
use actix_multipart::Multipart;
use actix_web::{web, App, Error, HttpResponse, HttpServer, Responder};
use futures_util::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::Path;
use std::process::Command;
use uuid::Uuid;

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

async fn index() -> impl Responder {
    actix_files::NamedFile::open_async("web-ui/static/index.html").await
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

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    // Initialize logging
    tracing_subscriber::fmt::init();
    
    println!("Starting Power Usage Tracking Web UI on http://localhost:8080");
    
    HttpServer::new(|| {
        App::new()
            .service(Files::new("/static", "web-ui/static").show_files_listing())
            .route("/", web::get().to(index))
            .route("/upload", web::post().to(upload_file))
            .route("/process", web::post().to(process_files))
            .route("/status", web::get().to(get_status))
    })
    .bind("127.0.0.1:8080")?
    .run()
    .await
} 