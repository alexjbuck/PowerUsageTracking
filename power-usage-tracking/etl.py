"""
Power Usage Tracking ETL Pipeline

This module processes Excel files from Dominion Energy containing power usage data,
transforms them into a normalized format, and stores them in a DuckDB-managed parquet database.
"""

import os
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

import duckdb
import pandas as pd
import polars as pl


class PowerUsageETL:
    """ETL pipeline for processing power usage data from Excel files."""
    
    def __init__(self, base_path: str = "."):
        self.base_path = Path(base_path)
        self.unprocessed_dir = self.base_path / "1.unprocessed"
        self.archived_dir = self.base_path / "2.archived"
        self.database_file = self.base_path / "power_usage_database.parquet"
        
        # Ensure directories exist
        self.unprocessed_dir.mkdir(exist_ok=True)
        self.archived_dir.mkdir(exist_ok=True)
    
    def get_excel_files(self) -> List[Path]:
        """Get all Excel files from the unprocessed directory."""
        return list(self.unprocessed_dir.glob("*.xlsx"))
    
    def extract_from_excel(self, file_path: Path) -> pl.DataFrame:
        """
        Extract data from Excel file's 'kW Usage Data' tab.
        
        Args:
            file_path: Path to the Excel file
            
        Returns:
            Polars DataFrame with extracted data
        """
        try:
            # Read the kW Usage Data tab
            df = pd.read_excel(file_path, sheet_name="kW Usage Data")
            
            # Convert to Polars for better performance
            df_pl = pl.from_pandas(df)
            
            print(f"Extracted {len(df_pl)} rows from {file_path.name}")
            return df_pl
            
        except Exception as e:
            print(f"Error reading {file_path}: {e}")
            return pl.DataFrame()
    
    def transform_data(self, df: pl.DataFrame) -> pl.DataFrame:
        """
        Transform wide data format to normalized schema.
        
        Performs a melt operation to convert 48 time columns into rows.
        
        Args:
            df: Raw DataFrame from Excel
            
        Returns:
            Transformed DataFrame with schema:
            - Account No (u32)
            - Recorder ID (u32) 
            - Datetime (timestamptz)
            - Power kW (f32)
            - Datetime modified (timestamptz)
        """
        if df.is_empty():
            return pl.DataFrame()
        
        # Get the time columns (all columns except the first 3)
        all_columns = df.columns
        id_columns = all_columns[:3]  # Account No, Recorder ID, Date
        time_columns = all_columns[3:]  # All the time columns
        
        # Rename the ID columns to match our target schema
        df = df.rename({
            id_columns[0]: "Account_No",
            id_columns[1]: "Recorder_ID", 
            id_columns[2]: "Date"
        })
        
        # Melt the time columns
        df_melted = df.melt(
            id_vars=["Account_No", "Recorder_ID", "Date"],
            value_vars=time_columns,
            variable_name="Time",
            value_name="Power_kW"
        )
        
        # Parse time column and combine with date to create datetime
        df_transformed = df_melted.with_columns([
            # Convert Date to datetime
            pl.col("Date").str.strptime(pl.Date, format="%m/%d/%Y"),
            
            # Clean up time string and parse
            pl.col("Time").str.replace(" kW", "").alias("Time_Clean"),
            
            # Convert Power_kW to float32
            pl.col("Power_kW").cast(pl.Float32),
            
            # Add datetime modified as current timestamp
            pl.lit(datetime.now(timezone.utc)).alias("Datetime_Modified")
        ])
        
        # Create full datetime by combining date and time
        df_transformed = df_transformed.with_columns([
            # Parse time and create datetime
            pl.when(pl.col("Time_Clean") == "12:00 AM")
            .then(pl.col("Date").dt.replace(hour=0, minute=0))
            .when(pl.col("Time_Clean") == "12:30 AM")
            .then(pl.col("Date").dt.replace(hour=0, minute=30))
            .when(pl.col("Time_Clean").str.contains("AM"))
            .then(
                pl.col("Date").dt.replace(
                    hour=pl.col("Time_Clean").str.extract(r"(\d+):").cast(pl.Int32) % 12,
                    minute=pl.when(pl.col("Time_Clean").str.contains(":30"))
                           .then(30).otherwise(0)
                )
            )
            .when(pl.col("Time_Clean").str.contains("PM"))
            .then(
                pl.col("Date").dt.replace(
                    hour=(pl.col("Time_Clean").str.extract(r"(\d+):").cast(pl.Int32) % 12) + 12,
                    minute=pl.when(pl.col("Time_Clean").str.contains(":30"))
                           .then(30).otherwise(0)
                )
            )
            .alias("Datetime")
        ])
        
        # Select final columns with proper schema
        final_df = df_transformed.select([
            pl.col("Account_No").cast(pl.UInt32),
            pl.col("Recorder_ID").cast(pl.UInt32),
            pl.col("Datetime").cast(pl.Datetime("us", "UTC")),
            pl.col("Power_kW"),
            pl.col("Datetime_Modified").cast(pl.Datetime("us", "UTC"))
        ])
        
        # Filter out any null power values
        final_df = final_df.filter(pl.col("Power_kW").is_not_null())
        
        print(f"Transformed into {len(final_df)} normalized rows")
        return final_df
    
    def load_to_database(self, new_data: pl.DataFrame) -> None:
        """
        Load transformed data into the DuckDB-managed parquet database.
        
        Handles deduplication based on Datetime, Power kW, Recorder ID, and Account No.
        Keeps the row with the latest Datetime_Modified for duplicates.
        
        Args:
            new_data: Transformed DataFrame to load
        """
        if new_data.is_empty():
            return
        
        # Connect to DuckDB
        conn = duckdb.connect()
        
        try:
            # Load existing data if database file exists
            if self.database_file.exists():
                existing_data = pl.read_parquet(self.database_file)
                print(f"Loaded {len(existing_data)} existing rows from database")
                
                # Combine new and existing data
                combined_data = pl.concat([existing_data, new_data])
            else:
                combined_data = new_data
                print("Creating new database file")
            
            # Deduplication: keep row with latest Datetime_Modified for each unique combination
            deduplicated_data = combined_data.sort("Datetime_Modified").unique(
                subset=["Account_No", "Recorder_ID", "Datetime", "Power_kW"],
                keep="last"
            )
            
            duplicates_removed = len(combined_data) - len(deduplicated_data)
            if duplicates_removed > 0:
                print(f"Removed {duplicates_removed} duplicate rows")
            
            # Write to parquet file
            deduplicated_data.write_parquet(self.database_file)
            print(f"Database updated with {len(deduplicated_data)} total rows")
            
        finally:
            conn.close()
    
    def archive_file(self, file_path: Path) -> None:
        """Move processed file to archived directory."""
        archive_path = self.archived_dir / file_path.name
        shutil.move(str(file_path), str(archive_path))
        print(f"Archived {file_path.name} to {archive_path}")
    
    def process_all_files(self) -> None:
        """Process all Excel files in the unprocessed directory."""
        excel_files = self.get_excel_files()
        
        if not excel_files:
            print("No Excel files found in unprocessed directory")
            return
        
        print(f"Found {len(excel_files)} files to process")
        
        for file_path in excel_files:
            try:
                print(f"\nProcessing {file_path.name}...")
                
                # Extract data from Excel
                raw_data = self.extract_from_excel(file_path)
                
                if raw_data.is_empty():
                    print(f"No data extracted from {file_path.name}, skipping")
                    continue
                
                # Transform data
                transformed_data = self.transform_data(raw_data)
                
                # Load to database
                self.load_to_database(transformed_data)
                
                # Archive the processed file
                self.archive_file(file_path)
                
                print(f"Successfully processed {file_path.name}")
                
            except Exception as e:
                print(f"Error processing {file_path.name}: {e}")
                # Don't archive files that failed to process
                continue
    
    def get_database_stats(self) -> None:
        """Print statistics about the current database."""
        if not self.database_file.exists():
            print("No database file exists yet")
            return
        
        df = pl.read_parquet(self.database_file)
        
        print(f"\nDatabase Statistics:")
        print(f"Total rows: {len(df)}")
        print(f"Date range: {df['Datetime'].min()} to {df['Datetime'].max()}")
        print(f"Unique accounts: {df['Account_No'].n_unique()}")
        print(f"Unique recorders: {df['Recorder_ID'].n_unique()}")
        print(f"Average power usage: {df['Power_kW'].mean():.2f} kW")


def run():
    """Main entry point for the power usage tracking ETL pipeline."""
    print("Power Usage Tracking ETL Pipeline")
    print("=" * 40)
    
    # Initialize ETL pipeline
    etl = PowerUsageETL("./data/")
    
    # Show current database stats
    etl.get_database_stats()
    
    # Process all unprocessed files
    etl.process_all_files()
    
    # Show updated database stats
    etl.get_database_stats()
    
    print("\nETL Pipeline completed!")


if __name__ == "__main__":
    run()
