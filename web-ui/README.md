# Power Usage Tracking Web UI

A simple web interface for uploading and processing Dominion Energy Excel files using drag-and-drop functionality.

## Features

- **Drag & Drop Upload**: Simply drag Excel files onto the drop zone or click to browse
- **Real-time Status**: View system status including unprocessed files, archived files, and database status
- **Processing Dashboard**: Monitor ETL processing with live logs
- **Modern UI**: Clean, responsive interface with smooth animations

## Prerequisites

- Rust (latest stable version)
- Python with the power-usage-tracking package installed
- The main project directory structure with `1.unprocessed` and `2.archived` folders

## Setup

1. **Install Rust dependencies**:

   ```bash
   cd web-ui
   cargo build --release
   ```

2. **Ensure Python ETL is available**:
   Make sure you can run the ETL script from the project root:

   ```bash
   python -m power_usage_tracking.etl
   ```

## Usage

1. **Start the web server**:

   ```bash
   cd web-ui
   cargo run --release
   ```

2. **Open your browser** and navigate to:

   ```text
   http://localhost:8080
   ```

3. **Upload files**:
   - Drag and drop Excel files onto the drop zone
   - Or click "Choose File" to browse and select files
   - Files are automatically saved to the `1.unprocessed` directory

4. **Process files**:
   - Click the "Process All Files" button to run the ETL pipeline
   - Monitor progress in the log section
   - View updated status after processing

## API Endpoints

- `GET /` - Main web interface
- `POST /upload` - Upload Excel files
- `POST /process` - Run ETL processing
- `GET /status` - Get system status

## File Structure

```text
web-ui/
├── Cargo.toml          # Rust dependencies
├── src/
│   └── main.rs         # Web server implementation
├── static/
│   └── index.html      # Frontend interface
└── README.md           # This file
```

## How it Works

1. **File Upload**: Files are uploaded via HTTP multipart form data and saved to `1.unprocessed/`
2. **Processing**: The web server calls the Python ETL script using subprocess
3. **Status Updates**: The UI polls the server for real-time status updates
4. **Logging**: Processing output is captured and displayed in the web interface

## Troubleshooting

- **Port already in use**: Change the port in `src/main.rs` (line with `.bind("127.0.0.1:8080")`)
- **Python ETL not found**: Ensure you're running from the correct directory and Python path is set
- **File upload fails**: Check that the `1.unprocessed` directory exists and is writable

## Development

To run in development mode with hot reloading:

```bash
cargo run
```

To build for production:

```bash
cargo build --release
```
