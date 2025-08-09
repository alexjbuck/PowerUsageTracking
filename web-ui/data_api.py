#!/usr/bin/env python3
"""
Power Usage Data API

This Flask API provides endpoints for loading and aggregating power usage data
from the parquet database.
"""

from flask import Flask, request, jsonify
from flask_cors import CORS
import polars as pl
from datetime import datetime, timedelta
import os
from typing import Optional, List, Dict, Any

app = Flask(__name__)
CORS(app)

DATABASE_PATH = "../data/power_usage_database.parquet"

def load_power_data(start_date: Optional[str] = None, 
                   end_date: Optional[str] = None,
                   aggregation: str = "30min") -> Dict[str, Any]:
    """
    Load power usage data with optional filtering and aggregation.
    
    Args:
        start_date: Start date filter (ISO format)
        end_date: End date filter (ISO format)
        aggregation: Aggregation level ("30min", "1hour", "3hour", "6hour", "1day", "7day", "1month")
    
    Returns:
        Dictionary with success status and data
    """
    if not os.path.exists(DATABASE_PATH):
        return {
            "success": False,
            "data": [],
            "aggregation": aggregation,
            "total_points": 0,
            "error": "Database file not found"
        }
    
    try:
        # Load the parquet file
        df = pl.read_parquet(DATABASE_PATH)
        
        # Apply date filters if provided
        if start_date:
            df = df.filter(pl.col("Datetime") >= start_date)
        if end_date:
            df = df.filter(pl.col("Datetime") <= end_date)
        
        # Apply aggregation based on the requested level
        if aggregation == "30min":
            # No aggregation, just select the columns
            result_df = df.select(["Datetime", "Power_kW"])
        else:
            # Apply time-based aggregation
            if aggregation == "1hour":
                every = timedelta(hours=1)
            elif aggregation == "3hour":
                every = timedelta(hours=3)
            elif aggregation == "6hour":
                every = timedelta(hours=6)
            elif aggregation == "1day":
                every = timedelta(days=1)
            elif aggregation == "7day":
                every = timedelta(days=7)
            elif aggregation == "1month":
                every = timedelta(days=30)
            else:
                every = timedelta(minutes=30)
            
            # Group by time windows and calculate mean
            result_df = df.group_by_dynamic(
                "Datetime",
                every=every,
                closed="left"
            ).agg(
                pl.col("Power_kW").mean().alias("Power_kW")
            )
        
        # Convert to list of dictionaries
        data = []
        for row in result_df.iter_rows(named=True):
            data.append({
                "datetime": row["Datetime"].isoformat() + "Z",
                "power_kw": float(row["Power_kW"])
            })
        
        return {
            "success": True,
            "data": data,
            "aggregation": aggregation,
            "total_points": len(data)
        }
        
    except Exception as e:
        return {
            "success": False,
            "data": [],
            "aggregation": aggregation,
            "total_points": 0,
            "error": str(e)
        }

@app.route('/api/power-usage', methods=['POST'])
def get_power_usage():
    """API endpoint for getting power usage data."""
    try:
        request_data = request.get_json()
        
        start_date = request_data.get('start_date')
        end_date = request_data.get('end_date')
        aggregation = request_data.get('aggregation', '30min')
        
        result = load_power_data(start_date, end_date, aggregation)
        return jsonify(result)
        
    except Exception as e:
        return jsonify({
            "success": False,
            "data": [],
            "aggregation": "error",
            "total_points": 0,
            "error": str(e)
        }), 500

@app.route('/api/stats', methods=['GET'])
def get_stats():
    """API endpoint for getting database statistics."""
    try:
        if not os.path.exists(DATABASE_PATH):
            return jsonify({
                "success": False,
                "error": "Database file not found"
            })
        
        df = pl.read_parquet(DATABASE_PATH)
        
        stats = {
            "success": True,
            "total_rows": len(df),
            "date_range": {
                "start": df["Datetime"].min().isoformat() + "Z",
                "end": df["Datetime"].max().isoformat() + "Z"
            },
            "power_stats": {
                "min": float(df["Power_kW"].min()),
                "max": float(df["Power_kW"].max()),
                "mean": float(df["Power_kW"].mean()),
                "std": float(df["Power_kW"].std())
            }
        }
        
        return jsonify(stats)
        
    except Exception as e:
        return jsonify({
            "success": False,
            "error": str(e)
        }), 500

if __name__ == '__main__':
    print("Starting Power Usage Data API on http://localhost:5001")
    app.run(host='0.0.0.0', port=5001, debug=True) 