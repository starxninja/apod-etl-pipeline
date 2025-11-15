"""
ETL Operations Module
Contains functions for Extract, Transform, and Load operations
"""

import os
import requests
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from datetime import datetime
import logging

logger = logging.getLogger(__name__)


def extract_apod_data(api_key: str) -> dict:
    """
    Step 1: Extract data from NASA APOD API
    
    Args:
        api_key: NASA API key
        
    Returns:
        dict: Raw JSON response from API
    """
    url = f"https://api.nasa.gov/planetary/apod?api_key={api_key}"
    
    try:
        logger.info(f"Extracting data from NASA APOD API: {url}")
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Successfully extracted data for date: {data.get('date', 'unknown')}")
        return data
    except requests.exceptions.RequestException as e:
        logger.error(f"Error extracting data from API: {str(e)}")
        raise


def transform_apod_data(raw_data: dict) -> pd.DataFrame:
    """
    Step 2: Transform raw JSON data into clean DataFrame
    
    Args:
        raw_data: Raw JSON response from API
        
    Returns:
        pd.DataFrame: Cleaned and structured data
    """
    try:
        logger.info("Transforming raw data into structured format")
        
        # Select fields of interest
        transformed_data = {
            'date': [raw_data.get('date', '')],
            'title': [raw_data.get('title', '')],
            'url': [raw_data.get('url', '')],
            'explanation': [raw_data.get('explanation', '')],
            'media_type': [raw_data.get('media_type', '')],
            'hdurl': [raw_data.get('hdurl', '')],
            'copyright': [raw_data.get('copyright', '')],
            'extracted_at': [datetime.now().isoformat()]
        }
        
        df = pd.DataFrame(transformed_data)
        logger.info(f"Successfully transformed data. Shape: {df.shape}")
        return df
    except Exception as e:
        logger.error(f"Error transforming data: {str(e)}")
        raise


def load_to_postgres(df: pd.DataFrame, 
                     host: str, 
                     port: int, 
                     database: str, 
                     user: str, 
                     password: str) -> None:
    """
    Step 3a: Load data to PostgreSQL database
    
    Args:
        df: DataFrame to load
        host: PostgreSQL host
        port: PostgreSQL port
        database: Database name
        user: Database user
        password: Database password
    """
    try:
        logger.info("Connecting to PostgreSQL database")
        conn = psycopg2.connect(
            host=host,
            port=port,
            database=database,
            user=user,
            password=password
        )
        
        # Create table if it doesn't exist
        create_table_query = """
        CREATE TABLE IF NOT EXISTS apod_data (
            id SERIAL PRIMARY KEY,
            date VARCHAR(50) NOT NULL,
            title TEXT NOT NULL,
            url TEXT NOT NULL,
            explanation TEXT,
            media_type VARCHAR(50),
            hdurl TEXT,
            copyright VARCHAR(255),
            extracted_at TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(date)
        );
        """
        
        cursor = conn.cursor()
        cursor.execute(create_table_query)
        conn.commit()
        logger.info("Table 'apod_data' created or already exists")
        
        # Insert data (using ON CONFLICT to handle duplicates)
        insert_query = """
        INSERT INTO apod_data (date, title, url, explanation, media_type, hdurl, copyright, extracted_at)
        VALUES %s
        ON CONFLICT (date) DO UPDATE SET
            title = EXCLUDED.title,
            url = EXCLUDED.url,
            explanation = EXCLUDED.explanation,
            media_type = EXCLUDED.media_type,
            hdurl = EXCLUDED.hdurl,
            copyright = EXCLUDED.copyright,
            extracted_at = EXCLUDED.extracted_at;
        """
        
        values = [tuple(row) for row in df.values]
        execute_values(cursor, insert_query, values)
        conn.commit()
        
        cursor.close()
        conn.close()
        logger.info("Successfully loaded data to PostgreSQL")
        
    except Exception as e:
        logger.error(f"Error loading data to PostgreSQL: {str(e)}")
        raise


def load_to_csv(df: pd.DataFrame, filepath: str) -> None:
    """
    Step 3b: Load data to CSV file
    
    Args:
        df: DataFrame to save
        filepath: Path to CSV file
    """
    try:
        logger.info(f"Saving data to CSV: {filepath}")
        
        # Create directory if it doesn't exist
        os.makedirs(os.path.dirname(filepath) if os.path.dirname(filepath) else '.', exist_ok=True)
        
        # Validate DataFrame is not empty
        if df.empty:
            logger.error("DataFrame is empty, cannot save to CSV!")
            raise ValueError("Cannot save empty DataFrame to CSV")
        
        # Append to CSV if file exists, otherwise create new
        if os.path.exists(filepath) and os.path.getsize(filepath) > 0:
            try:
                existing_df = pd.read_csv(filepath)
                # Remove empty rows (rows where all values are NaN or empty strings)
                existing_df = existing_df.dropna(how='all')
                # Also remove rows where date is empty or NaN
                if 'date' in existing_df.columns:
                    existing_df = existing_df[existing_df['date'].notna() & (existing_df['date'] != '')]
                
                # Check if date already exists
                if 'date' in existing_df.columns and len(df) > 0 and not df.empty and df['date'].iloc[0] in existing_df['date'].values:
                    logger.info("Data for this date already exists in CSV, updating...")
                    # Update existing row
                    existing_df.loc[existing_df['date'] == df['date'].iloc[0], :] = df.iloc[0]
                    existing_df.to_csv(filepath, index=False)
                    logger.info(f"Updated existing data in CSV. Total rows: {len(existing_df)}")
                else:
                    # Append new data
                    combined_df = pd.concat([existing_df, df], ignore_index=True)
                    combined_df.to_csv(filepath, index=False)
                    logger.info(f"Appended new data to existing CSV. Total rows: {len(combined_df)}")
            except Exception as e:
                logger.warning(f"Error reading existing CSV, creating new file: {str(e)}")
                df.to_csv(filepath, index=False)
                logger.info(f"Created new CSV file with {len(df)} row(s)")
        else:
            df.to_csv(filepath, index=False)
            logger.info(f"Created new CSV file with {len(df)} row(s)")
            
    except Exception as e:
        logger.error(f"Error saving data to CSV: {str(e)}")
        raise

