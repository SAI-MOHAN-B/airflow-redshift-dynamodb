# Airflow DAG for Spotify KPI Calculations
# This DAG orchestrates the calculation and storage of key performance indicators (KPIs)
# from Spotify streaming data. It performs the following operations:
# 1. Validates datasets (songs, users, streams) from S3 to ensure all required columns are present
# 2. Calculates genre-level KPIs including listen counts, popularity index, average duration, 
#     and most popular tracks per genre and date
# 3. Calculates hourly KPIs including unique listeners, top artists, session counts, track 
#     diversity, and engagement by age group
# 4. Upserts calculated KPIs to Redshift tables using a merge strategy
# 5. Archives processed stream files to S3 after successful calculation
# Key components:
# - validate_datasets(): Validates presence of required columns in source datasets
# - calculate_genre_level_kpis(): Aggregates streaming data by genre and calculates metrics
# - calculate_hourly_kpis(): Aggregates streaming data by hour and calculates hourly metrics
# - upsert_to_redshift(): Performs upsert operations to Redshift using temporary tables
# - move_processed_files(): Archives processed stream files to S3 archive location
# - branch_task(): Conditionally branches DAG based on validation results
# Dependencies:
# - Requires Redshift connection configured as 'redshift_default'
# - S3 bucket: spotify-dev-data002
# - Expects CSV files in spotify_data/ directory structure
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator,BranchPythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.empty import EmptyOperator
import pandas as pd
import boto3
import logging

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes= 1),
}
bucket_name = 'spotify-dev-data002'
songs_file_path = 'spotify_data/songs.csv'
users_file_path = 'spotify_data/users.csv'
streams_prefix = 'spotify_data/streams/'
archive_prefix = 'spotify_data/streams/archive/'

required_columns = {
    'songs': ['id', 'track_id', 'artists', 'album_name', 'track_name', 'popularity',
              'duration_ms', 'explicit', 'danceability', 'energy', 'key', 'loudness',
              'mode', 'speechiness', 'acousticness', 'instrumentalness', 'liveness',
              'valence', 'tempo', 'time_signature', 'track_genre'],
    'streams': ['user_id', 'track_id', 'listen_time'],
    'users': ['user_id', 'user_name', 'user_age', 'user_country', 'created_at']
}

def list_s3_files(prefix, bucket_name=bucket_name):
    """List all files in an S3 bucket that match the prefix."""
    s3 = boto3.client('s3')
    try:
        response = s3.list_objects_v2(Bucket=bucket_name, Prefix=prefix)
        files = [content['Key'] for content in response.get('Contents', []) if content['Key'].endswith('.csv')]
        logging.info(f"Found {len(files)} files in bucket {bucket_name} with prefix {prefix}")
        return files
    except Exception as e:
        logging.error(f"failed to list files in prefix {prefix} from s3 {str(e)}")
        raise Exception(f"Failed to list files in prefix {prefix} from S3: {str(e)}")
    
def read_s3_csv(file_name,bucket=bucket_name):
    """" Helper function to read a CSV file from S3 and return a pandas DataFrame."""
    s3 = boto3.client('s3')
    try:
        obj = s3.get_object(Bucket=bucket, Key=file_name)
        logging.info(f"Successfully retrieved file {file_name} from S3 bucket {bucket}")
        return pd.read_csv(obj['Body'])
    except Exception as e:
        logging.error(f"Failed to read file {file_name} from S3 bucket {bucket}: {str(e)}")
        raise Exception(f"Failed to read file {file_name} from S3 bucket {bucket}: {str(e)}")
def validate_datasets():
    validation_results = {}
    try:
        songs_data = read_s3_csv(songs_file_path)
        missing_columns = set(required_columns['songs']) - set(songs_data.columns)
        if not missing_columns:
            validation_results['songs'] = True
            logging.info("All required columns are present in songs data set")
        else:
            validation_results['songs'] = False
            logging.error(f"Missing columns in songs data: {missing_columns}")
    except Exception as e:
        validation_results['songs'] = False
        logging.error(f"Error validating songs dataset: {str(e)}")

    # Validate user dataset
    try:
        users_data = read_s3_csv(users_file_path)
        missing_columns = set(required_columns['users']) - set(users_data.columns)
        if not missing_columns:
            validation_results['users'] = True
            logging.info("All required columns are present in users data set")
        else:
            validation_results['users'] = False
            logging.error(f"Missing columns in users data: {missing_columns}")
    except Exception as e:
        validation_results['users'] = False
        logging.error(f"Error validating users dataset: {str(e)}")
    # validate streams dataset 
    try:
        stream_files = list_s3_files(streams_prefix)
        for stream_file in stream_files:
            streams_data = read_s3_csv(stream_file)
            missing_columns = set(required_columns['streams']) - set(streams_data.columns)
            if not missing_columns:
                validation_results[stream_file] = True
                logging.info(f"All required columns are present in stream file {stream_file}")
            else:
                validation_results[stream_file] = False
                logging.error(f"Missing columns in stream file {stream_file}: {missing_columns}")
    except Exception as e:
        validation_results['streams'] = False
        logging.error(f"Error validating streams dataset: {str(e)}")
        raise
    return validation_results

def branch_task(ti):
    validation_results = ti.xcom_pull(task_ids='validate_datasets')
    if all(validation_results.values()):
        return 'calculate_genre_level_kpis'
    else:
        return 'calculate_genre_level_kpis'

def upsert_to_redshift(df,table_name,id_columns):
    redshift_hook = PostgresHook(postgres_conn_id='redshift_default')
    conn = redshift_hook.get_conn()
    cursor = conn.cursor()
    try:
        data_tuples = [tuple(x) for x in df.to_numpy()]
        cols = ','.join(list(df.columns))
        vals = ','.join(['%s']*len(df.columns))
        tmp_table_query = f"INSERT INTO reporting_Schema.tmp_{table_name} ({cols}) VALUES ({vals})"
        cursor.executemany(tmp_table_query, data_tuples)
        deleta_condition = ' AND '.join(f'tmp_{table_name}.{col} = {table_name}.{col}' for col in id_columns)
        merge_query = f"""
            BEGIN;
            DELETE FROM reporting_Schema.{table_name}
            USING reporting_Schema.tmp_{table_name}
            WHERE {deleta_condition};
            
            INSERT INTO reporting_Schema.{table_name} ({cols})
            SELECT {cols} FROM reporting_Schema.tmp_{table_name};
            TRUNCATE TABLE reporting_Schema.tmp_{table_name};
            COMMIT;
        """
        cursor.execute(merge_query)
        conn.commit()
        logging.info(f"Successfully upserted data into Redshift table {table_name}")
    except Exception as e:
        logging.error(f"Error preparing data for upsert to Redshift: {str(e)}")
        raise Exception(f"Error preparing data for upsert to Redshift: {str(e)}")
    finally:
        cursor.close()
        conn.close()  
def calculate_genre_level_kpis():
     stream_files = list_s3_files(streams_prefix)
     streams_data = pd.concat([read_s3_csv(file) for file in stream_files], ignore_index=True)
     songs_data = read_s3_csv(songs_file_path)
     users_data = read_s3_csv(users_file_path)
     streams_data['listen_date'] = pd.to_datetime(streams_data['listen_time']).dt.date
     merged_data = streams_data.merge(songs_data, on='track_id', how='left')

     genre_listen_count = merged_data.groupby(['listen_date','track_genre']).size().reset_index(name='listen_count')
     merged_data['duration_seconds'] = merged_data['duration_ms'] / 1000
     avg_duration = merged_data.groupby(['listen_date','track_genre'])['duration_seconds'].mean().reset_index(name='average_duration')
     total_listens = merged_data.groupby('listen_date').size().reset_index(name='total_listens')
     genre_listen_count = genre_listen_count.merge(total_listens, on='listen_date')
     genre_listen_count['popularity_index'] = genre_listen_count['listen_count'] / genre_listen_count['total_listens']

     most_popular_track = merged_data.groupby(['listen_date','track_genre','track_id']).size().reset_index(name='track_count')
     most_popular_track = most_popular_track.sort_values(by=['listen_date','track_genre','track_count'], ascending=[True,True,False])
     most_popular_track = most_popular_track.drop_duplicates(subset=['listen_date','track_genre'],keep='first').rename(columns={'track_id':'most_popular_track_id'})

     final_kpis = genre_listen_count[['listen_date','track_genre','listen_count','popularity_index']]
     final_kpis = final_kpis.merge(avg_duration, on=['listen_date','track_genre'])
     final_kpis = final_kpis.merge(most_popular_track[['listen_date','track_genre','most_popular_track_id']], on=['listen_date','track_genre'])
     upsert_to_redshift(final_kpis,'genre_level_kpis',['listen_date','track_genre'])

def calculate_hourly_kpis():
         stream_files = list_s3_files(streams_prefix)
         streams_data = pd.concat([read_s3_csv(file) for file in stream_files],ignore_index=True)
         songs_data = read_s3_csv(songs_file_path)
         users_data = read_s3_csv(users_file_path)

         streams_data['listen_date'] = pd.to_datetime(streams_data['listen_time']).dt.date
         streams_data['listen_hour'] = pd.to_datetime(streams_data['listen_time']).dt.hour
         full_data = streams_data.merge(songs_data,on='track_id').merge(users_data,on='user_id')

         # KPI 1: Hourly Unique Listeners
         hourly_unique_listeners = full_data.groupby(['listen_date','listen_hour'])['user_id'].nunique().reset_index(name='unique_listeners')
         
         # KPI 2: Top Listened Artist per Hour
         artist_listen_count = full_data.groupby(['listen_date','listen_hour','artists']).size().reset_index(name='listen_count')
         top_artist = artist_listen_count.loc[artist_listen_count.groupby(['listen_date','listen_hour'])['listen_count'].idxmax()]
         top_artist = top_artist.rename(columns={'artists':'top_artist'})
         
         # KPI 3: Listening Sessions per User per Hour
         full_data['session_id'] = full_data['user_id'].astype(str) + '_' + full_data['listen_time'].astype(str)
         sessions_per_user = full_data.groupby(['listen_date','listen_hour','user_id']).nunique('session_id').reset_index()
         avg_sessions_per_user = sessions_per_user.groupby(['listen_date','listen_hour'])['session_id'].mean().reset_index(name='avg_sessions_per_user')

         # KPI 4:Hourly Track Diversity Index
         track_diversity = full_data.groupby(['listen_date','listen_hour'])['track_id'].agg(['nunique','count']).reset_index()
         track_diversity['diversity_index'] = track_diversity['nunique'] / track_diversity['count']
        
        # KPI 5: Most Engaged User Group by Age Per Hour
         users_data['age_group'] = pd.cut(users_data['user_age'], bins=[0,25,35,45,55,65,100], labels=['18-25', '26-35', '36-45', '46-55', '56-65', '65+'])
         user_group_engagement = full_data.merge(users_data,on='user_id').groupby(['listen_date','listen_hour','age_group']).size().reset_index(name='streams')
         most_engagaed_group = user_group_engagement.loc[user_group_engagement.groupby(['listen_date','listen_hour'])['streams'].idxmax()].rename(columns={'age_group':'most_engaged_age_group'})

         # Combine all KPIs into a single DataFrame
         final_kpis = hourly_unique_listeners.merge(top_artist,on=['listen_date','listen_hour'])
         final_kpis = final_kpis.merge(avg_sessions_per_user,on=['listen_date','listen_hour'])
         final_kpis = final_kpis.merge(track_diversity[['listen_date','listen_hour','diversity_index']],on=['listen_date','listen_hour'])
         final_kpis = final_kpis.merge(most_engagaed_group[['listen_date','listen_hour','most_engaged_age_group']],on=['listen_date','listen_hour'])

         # Handle Potentioal Column Name Conflicts
         final_kpis = final_kpis.rename(columns={'listen_counts_x':'listen_counts'})

         # select the final columns explicitly to match the redshift table schema
         final_kpis = final_kpis[['listen_date','listen_hour','unique_listeners','top_artist','avg_sessions_per_user','diversity_index','most_engaged_age_group']]
         logging.info("Calculated hourly KPIs successfully, now upserting to Redshift")
         logging.info(final_kpis.columns)
         upsert_to_redshift(final_kpis,'hourly_kpis',['listen_date','listen_hour'])
    
def move_processed_files():
    s3 = boto3.client('s3')
    try:
       stream_files = list_s3_files(streams_prefix)
       for file in stream_files:
           copy_source = {'Bucket': bucket_name, 'Key': file}
           destination_key = file.replace('spotify_data/streams/', 'spotify_data/streams/archive/')
           s3.copy_object(CopySource=copy_source, Bucket=bucket_name, Key=destination_key)
           s3.delete_object(Bucket=bucket_name, Key=file)
           logging.info(f"Moved processed file {file} to archive location {destination_key}")
    except Exception as e:
        logging.error(f"Failed to move files from {streams_prefix} to {archive_prefix}")
    
with DAG('song_kpi_calculations', default_args=default_args) as dag:
     validate_task = PythonOperator(
         task_id='validate_datasets',
         python_callable=validate_datasets
     )
     branching = BranchPythonOperator(
         task_id='branching',
         python_callable=branch_task
     )
     calculate_genre_kpis = PythonOperator(
         task_id='calculate_genre_level_kpis',
         python_callable=calculate_genre_level_kpis
     )
     calculate_hourly_kpis = PythonOperator(
         task_id='calculate_hourly_kpis',
         python_callable=calculate_hourly_kpis
     )
     move_files_task = PythonOperator(
         task_id='move_processed_files',
         python_callable=move_processed_files
     )
     end_task = EmptyOperator(task_id='end_dag')

     validate_task >> branching >> [calculate_genre_kpis, end_task]
     calculate_genre_kpis >> calculate_hourly_kpis >> move_files_task >> end_task



     