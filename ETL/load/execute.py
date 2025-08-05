import sys
import os
import psycopg2
from pyspark.sql import SparkSession

def create_spark_session():
    print("Creating SparkSession...")
    return SparkSession.builder.appName("SpotifyDataLoad").getOrCreate()

def create_tables():
    print("Connecting to PostgreSQL and creating tables...")
    conn=None
    try:
        conn = psycopg2.connect(
            dbname="postgres",
            user="postgres",
            password="postgres", 
            host="localhost",
            port="5432"
        )
        cur = conn.cursor()

        queries = [
            """
            CREATE TABLE IF NOT EXISTS master_table(
               track_id VARCHAR(50),
               track_name TEXT,
               track_popularity INTEGER,
               artist_id VARCHAR(50),
               artist_name TEXT,
               followers FLOAT,
               genres TEXT,
               artist_popularity INTEGER,
               danceability FLOAT,
               energy FLOAT,
               tempo FLOAT,
               related_ids TEXT[]
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS artist_track (
                id VARCHAR(50),
                artist_id VARCHAR(50)
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS track_metadata (
                id VARCHAR(50) PRIMARY KEY,
                name TEXT,
                popularity INTEGER,
                duration_ms INTEGER,
                danceability FLOAT,
                energy FLOAT,
                tempo FLOAT
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS artist_metadata (
                id VARCHAR(50) PRIMARY KEY,
                name TEXT,
                followers FLOAT,
                Popularity INTEGER
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS recommendations_exploded(
                id VARCHAR(50),
                Related_id VARCHAR(50)
            );
            """
        ]

        for query in queries:
            cur.execute(query)
            print("Executed table creation query.")

        conn.commit()
        print("All tables created and committed successfully.")
        cur.close()
        conn.close()

    except Exception as e:
        print(f"Error creating tables: {e}")

def transfer_data_to_postgres(spark, input_dir):

    jdbc_url = "jdbc:postgresql://localhost:5432/postgres"
    connection_properties = {
        "user": "postgres",
        "password": "postgres", 
        "driver": "org.postgresql.Driver"
    }

    tables = [
        ("stage2/master_table", "master_table"),
        ("stage3/recommendation_exploded", "recommendations_explode"),
        ("stage3/artist_track", "artist_track"),
        ("stage3/track_metadata", "track_metadata"),
        ("stage3/artists_metadata", "artist_metadata")
    ]

    for parquet_path, table_name in tables:
        try:
            df=spark.read.parquet(os.path.join(input_dir,parquet_path))
            mode="append" if 'master' in parquet_path else "overwrite"
            df.write \
                .mode(mode)\
                .jdbc(url=jdbc_url, table=table_name ,properties=connection_properties)

            print(f"loaded{table_name} to POstgreSQL")
        except Exception as e:
            print(f"Error loading {table_name}: {e}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python load/execute.py <path_to_transformed_data>")
        sys.exit(1)

    transformed_data_dir = sys.argv[1]

    if not os.path.exists(transformed_data_dir):
        print(f" Directory not found: {transformed_data_dir}")
        sys.exit(1)

    spark = create_spark_session()
    create_tables()
    transfer_data_to_postgres(spark, transformed_data_dir)
