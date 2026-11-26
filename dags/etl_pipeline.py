from portfolio_config import get_connection, source_database, output_table
from datetime import datetime, timedelta
import pandas as pd
from io import StringIO
import requests
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

def ch_get_df(query):
    connection = get_connection()
    # Explicit headers prevent the first data row being interpreted as column names.
    query = query.rstrip().rstrip(';') + " FORMAT TSVWithNames"
    response = requests.post(
        connection['host'], data=query.encode('utf-8'),
        auth=(connection['user'], connection['password']), timeout=60,
    )
    response.raise_for_status()
    return pd.read_csv(StringIO(response.text), sep='\t')


def ch_execute(query, data=None):
    connection = get_connection(write=True)
    response = requests.post(
        connection['host'],
        params={'query':query} if data is not None else None,
        data=data if data is not None else query.encode('utf-8'),
        auth=(connection['user'], connection['password']), timeout=60,
    )
    response.raise_for_status()
    return response.text


default_args = {
    'owner': 'vrrbnn',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2026, 6, 21),
}

schedule_interval = '0 6 * * *'  

@dag(default_args=default_args,
     schedule_interval=schedule_interval,
     catchup=False)

def etl_feed_message():

    @task
    def extract_feed():
        query = f"""
        SELECT
            toDate(time) AS event_date,
            user_id,
            sum(action = 'view') AS views,
            sum(action = 'like') AS likes
        FROM {source_database()}.feed_actions
        WHERE toDate(time) = yesterday()
        GROUP BY event_date, user_id
        """
        df = ch_get_df(query)
        return df
    
    @task
    def extract_message():
        query = f"""
        SELECT event_date, user_id,
            sum(messages_sent) AS messages_sent,
            sum(messages_received) AS messages_received,
            sum(users_sent) AS users_sent,
            sum(users_received) AS users_received
        FROM (
            SELECT toDate(time) AS event_date, user_id,
                count() AS messages_sent, 0 AS messages_received,
                uniqExact(receiver_id) AS users_sent, 0 AS users_received
            FROM {source_database()}.message_actions
            WHERE toDate(time) = yesterday()
            GROUP BY event_date, user_id
            UNION ALL
            SELECT toDate(time) AS event_date, receiver_id AS user_id,
                0 AS messages_sent, count() AS messages_received,
                0 AS users_sent, uniqExact(message_events.user_id) AS users_received
            FROM {source_database()}.message_actions AS message_events
            WHERE toDate(time) = yesterday()
            GROUP BY event_date, receiver_id
        )
        GROUP BY event_date, user_id
        """
        df = ch_get_df(query)
        return df
    
    @task
    def join_data(df_feed, df_msg):
        df = pd.merge(df_feed, df_msg, on=['event_date', 'user_id'], how='outer')
        df.fillna(0, inplace=True)
        return df
    
    @task
    def enrich_dimensions(df):
        query_attrs = f"""
        SELECT DISTINCT
            user_id,
            gender,
            age,
            os
        FROM {source_database()}.feed_actions
        WHERE toDate(time) = yesterday()
        """
        df_attrs = ch_get_df(query_attrs)
        df_attrs = df_attrs.drop_duplicates('user_id')
        df = pd.merge(df, df_attrs, on='user_id', how='left', validate='many_to_one')
        df[['gender', 'age']] = df[['gender', 'age']].fillna(-1)
        df['os'] = df['os'].fillna('unknown')
        return df
    
    @task
    def aggregate_by_os(df):
        grouped = df.groupby(['event_date', 'os'], as_index=False).agg({
            'views': 'sum',
            'likes': 'sum',
            'messages_received': 'sum',
            'messages_sent': 'sum',
            'users_received': 'sum',
            'users_sent': 'sum'
        })
        grouped.rename(columns={'os': 'dimension_value'}, inplace=True)
        grouped['dimension_value'] = grouped['dimension_value'].astype(str)
        grouped['dimension'] = 'os'
        return grouped[['event_date', 'dimension', 'dimension_value',
                        'views', 'likes', 'messages_received',
                        'messages_sent', 'users_received', 'users_sent']]

    @task
    def aggregate_by_gender(df):
        grouped = df.groupby(['event_date', 'gender'], as_index=False).agg({
            'views': 'sum',
            'likes': 'sum',
            'messages_received': 'sum',
            'messages_sent': 'sum',
            'users_received': 'sum',
            'users_sent': 'sum'
        })
        grouped.rename(columns={'gender': 'dimension_value'}, inplace=True)
        grouped['dimension_value'] = grouped['dimension_value'].astype(str)
        grouped['dimension'] = 'gender'
        return grouped[['event_date', 'dimension', 'dimension_value',
                        'views', 'likes', 'messages_received',
                        'messages_sent', 'users_received', 'users_sent']]

    @task
    def aggregate_by_age(df):
        grouped = df.groupby(['event_date', 'age'], as_index=False).agg({
            'views': 'sum',
            'likes': 'sum',
            'messages_received': 'sum',
            'messages_sent': 'sum',
            'users_received': 'sum',
            'users_sent': 'sum'
        })
        grouped.rename(columns={'age': 'dimension_value'}, inplace=True)
        grouped['dimension_value'] = grouped['dimension_value'].astype(str)
        grouped['dimension'] = 'age'
        return grouped[['event_date', 'dimension', 'dimension_value',
                        'views', 'likes', 'messages_received',
                        'messages_sent', 'users_received', 'users_sent']]
    
    @task
    def union_slices(df_os, df_gender, df_age):
        return pd.concat([df_os, df_gender, df_age], ignore_index=True)
    
    @task
    def load_to_clickhouse(df_final):
        table_name = output_table()

        create_query = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            event_date Date,
            dimension String,
            dimension_value String,
            views UInt64,
            likes UInt64,
            messages_received UInt64,
            messages_sent UInt64,
            users_received UInt64,
            users_sent UInt64
        ) ENGINE = MergeTree()
        ORDER BY (event_date, dimension, dimension_value)
        """
        ch_execute(create_query)

        from io import StringIO
        import csv

        buffer = StringIO()
        writer = csv.writer(buffer)
        writer.writerows(df_final.values.tolist())
        buffer.seek(0)

        insert_query = f"INSERT INTO {table_name} FORMAT CSV"
        ch_execute(insert_query, data=buffer.getvalue().encode('utf-8'))

        return f"Data loaded into {table_name}"
    
    feed_df = extract_feed()
    msg_df = extract_message()

    joined = join_data(feed_df, msg_df)
    enriched = enrich_dimensions(joined)


    df_os = aggregate_by_os(enriched)
    df_gender = aggregate_by_gender(enriched)
    df_age = aggregate_by_age(enriched)

    final_df = union_slices(df_os, df_gender, df_age)
    load_task = load_to_clickhouse(final_df)


    feed_df >> joined
    msg_df >> joined
    joined >> enriched
    enriched >> [df_os, df_gender, df_age]   
    [df_os, df_gender, df_age] >> final_df
    final_df >> load_task


dag_instance = etl_feed_message()
