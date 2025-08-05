import sys
import os
from pyspark.sql import SparkSession
from pyspark.sql import types as T
from pyspark.sql import functions as F

def create_spark_session():
    return SparkSession.builder.appName("SpotifyDataTransform").getOrCreate()

def load_and_clean(spark, input_dir, output_dir):
    artists_schema = T.StructType([
        T.StructField("id", T.StringType(), False),
        T.StructField("followers", T.FloatType(), False),
        T.StructField("genres", T.StringType(), False),
        T.StructField("name", T.StringType(), False),
        T.StructField("popularity", T.IntegerType(), False)
    ])
    
    recommendations_schema = T.StructType([
        T.StructField("id", T.StringType(), False),
        T.StructField("related_ids", T.ArrayType(T.StringType()), True)
    ])
    
    track_schema = T.StructType([
        T.StructField("id", T.StringType(), False),
        T.StructField("name", T.StringType(), True),
        T.StructField("popularity", T.IntegerType(), True),
        T.StructField("duration_ms", T.IntegerType(), True),
        T.StructField("explicit", T.IntegerType(), True),
        T.StructField("artists", T.StringType(), False),
        T.StructField("id_artists", T.StringType(), True),
        T.StructField("release_date", T.StringType(), True),
        T.StructField("danceability", T.FloatType(), True),
        T.StructField("energy", T.FloatType(), True),
        T.StructField("key", T.IntegerType(), False),
        T.StructField("loudness", T.FloatType(), True),
        T.StructField("mode", T.IntegerType(), True),
        T.StructField("speechiness", T.FloatType(), True),
        T.StructField("acousticness", T.FloatType(), True),
        T.StructField("instrumentalness", T.FloatType(), False),
        T.StructField("liveness", T.FloatType(), True),
        T.StructField("valence", T.FloatType(), True),
        T.StructField("tempo", T.FloatType(), True),
        T.StructField("time_signature", T.IntegerType(), True),
        T.StructField("album_id", T.StringType(), True)
    ])
    
    # Load files
    artists_df = spark.read.schema(artists_schema).csv(os.path.join(input_dir, "artists.csv"), header=True)
    recommendations_df = spark.read.schema(recommendations_schema).json(os.path.join(input_dir, "fixed_da.json"))
    tracks_df = spark.read.schema(track_schema).csv(os.path.join(input_dir, "tracks.csv"), header=True)

    # Clean data
    artists_df = artists_df.dropDuplicates(["id"]).filter("id is not null")
    tracks_df = tracks_df.dropDuplicates(["id"]).filter("id is not null")
    recommendations_df = recommendations_df.dropDuplicates(["id"]).filter("id is not null")

    # Save cleaned data
    artists_df.write.mode("overwrite").parquet(os.path.join(output_dir, "artists"))
    tracks_df.write.mode("overwrite").parquet(os.path.join(output_dir, "tracks"))
    recommendations_df.write.mode("overwrite").parquet(os.path.join(output_dir, "recommendations"))
    print("Stage1: Cleaned data saved")
    return artists_df, tracks_df, recommendations_df

def create_master_table(artists_df, tracks_df, recommendations_df, output_dir):
    tracks_df = tracks_df.withColumn("id_artists_array", F.from_json(F.col("id_artists"), F.ArrayType(F.StringType())))
    exploded_tracks = tracks_df.select("id", "name", "popularity", "id_artists_array") \
                               .withColumn("artist_id", F.explode(F.col("id_artists_array")))

    master_df = exploded_tracks.join(artists_df, exploded_tracks.artist_id == artists_df.id, "left") \
        .select(
            exploded_tracks.id.alias("track_id"),
            exploded_tracks.name.alias("track_name"),
            exploded_tracks.popularity.alias("track_popularity"),
            artists_df.id.alias("artists_id"),
            artists_df.name.alias("artists_name"),
            artists_df.followers,
            artists_df.genres,
            artists_df.popularity.alias("artists_popularity")
        )
    
    master_df = master_df.join(recommendations_df, master_df.artists_id == recommendations_df.id, "left") \
        .select(
            master_df.track_id,
            master_df.track_name,
            master_df.track_popularity,
            master_df.artists_id.alias("artist_id"),
            master_df.artists_name.alias("artist_name"),
            master_df.followers,
            master_df.genres,
            master_df.artists_popularity.alias("artist_popularity"),
            recommendations_df.related_ids
        )

    master_df.write.mode("overwrite").parquet(os.path.join(output_dir, "stage2", "master_table"))
    print("Stage 2: Master table saved")

def create_additional_datasets(output_dir, artists_df, tracks_df, rec_df):
    exploded_rec = rec_df.withColumn("related_id", F.explode("related_ids")) \
                         .select("id", "related_id")
    exploded_rec.write.mode("overwrite").parquet(os.path.join(output_dir, "stage3", "recommendation_exploded"))

    exploded_tracks = tracks_df.withColumn("id_artists_array", F.from_json(F.col("id_artists"), T.ArrayType(T.StringType()))) \
                               .withColumn("artists_id", F.explode("id_artists_array")) \
                               .select("id", "artists_id")
    exploded_tracks.write.mode("overwrite").parquet(os.path.join(output_dir, "stage3", "artist_track"))

    tracks_metadata = tracks_df.select("id", "name", "popularity", "duration_ms", "danceability", "energy", "tempo")
    tracks_metadata.write.mode("overwrite").parquet(os.path.join(output_dir, "stage3", "track_metadata"))

    artists_metadata = artists_df.select("id", "name", "followers", "popularity")
    artists_metadata.write.mode("overwrite").parquet(os.path.join(output_dir, "stage3", "artists_metadata"))

    print("Stage 3: Query-optimized tables saved")

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python transform/execute.py <input_dir> <output_dir>")
        sys.exit(1)

    input_path = sys.argv[1]
    output_path = sys.argv[2]

    spark = create_spark_session()

    artists_df, tracks_df, rec_df = load_and_clean(spark, input_path, output_path)
    create_master_table(artists_df, tracks_df, rec_df, output_path)
    create_additional_datasets(output_path, artists_df, tracks_df, rec_df)

    print("Transformation completed!")