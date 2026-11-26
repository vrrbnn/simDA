from portfolio_config import get_connection, source_database, output_table
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
import io
import pandahouse as ph
from airflow.decorators import dag, task

#ТОКЕН И CHAT_ID - больше не нужны - через телеграм не получилось отправить - буду печатать в airflow

# ФУНКЦИЯ ДЛЯ ЗАГРУЗКИ ДАННЫХ
def get_data():
    connection = get_connection()
    q = f"""
    SELECT
        toDate(time) AS event_date,
        COUNT(DISTINCT user_id) AS DAU,
        SUM(action = 'view') AS views,
        SUM(action = 'like') AS likes,
        SUM(action = 'like') / nullIf(SUM(action = 'view'), 0) AS CTR
    FROM {source_database()}.feed_actions
    WHERE event_date BETWEEN today() - 7 AND yesterday()
    GROUP BY event_date
    ORDER BY event_date
    """
    df = ph.read_clickhouse(q, connection=connection)
    return df

# ФУНКЦИЯ ДЛЯ ТЕКСТА
def create_text(df):
    yesterday_date = (datetime.now() - timedelta(days=1)).date()
    yesterday = df[pd.to_datetime(df['event_date']).dt.date == yesterday_date]
    if yesterday.empty:
        return f"Нет данных за {yesterday_date}."
    row = yesterday.iloc[0]
    msg = (
        f"Отчёт за {row.event_date}\n"
        f"DAU: {row.DAU:,}\n"
        f"Просмотры: {row.views:,}\n"
        f"Лайки: {row.likes:,}\n"
        f"CTR: {row.CTR:.2%}"
    )
    return msg

# ФУНКЦИЯ ДЛЯ ГРАФИКА
def create_plot(df):
    plt.figure(figsize=(12, 6))
    sns.set_style("whitegrid")

    plt.subplot(2, 2, 1)
    sns.lineplot(data=df, x='event_date', y='DAU', marker='o')
    plt.title('DAU за 7 дней')
    plt.xticks(rotation=45)

    plt.subplot(2, 2, 2)
    sns.lineplot(data=df, x='event_date', y='views', marker='o', color='green')
    plt.title('Просмотры за 7 дней')
    plt.xticks(rotation=45)

    plt.subplot(2, 2, 3)
    sns.lineplot(data=df, x='event_date', y='likes', marker='o', color='orange')
    plt.title('Лайки за 7 дней')
    plt.xticks(rotation=45)

    plt.subplot(2, 2, 4)
    sns.lineplot(data=df, x='event_date', y='CTR', marker='o', color='red')
    plt.title('CTR за 7 дней')
    plt.xticks(rotation=45)

    plt.tight_layout()

    plot_object = io.BytesIO()
    plt.savefig(plot_object, format='png')
    plot_object.seek(0)
    plot_object.name = 'report_plot.png'
    plt.close()
    return plot_object

# DAG
default_args = {
    'owner': 'vrrbnn',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2026, 6, 28),
}

schedule_interval = '0 8 * * *'  

@dag(default_args=default_args,
     schedule_interval=schedule_interval,
     catchup=False)
def final_report_dag_task1():

    @task
    def extract_data():
        return get_data()

    @task
    def build_text(df):
        return create_text(df)

    @task
    def build_plot(df):
        return create_plot(df)

    @task
    def print_report(text, plot):
        # Печатаем текст в лог Airflow
        print(text)
        # График сохраняется в локальную файловую систему worker.
        with open('/tmp/report_plot.png', 'wb') as f:
            f.write(plot.getvalue())
        print("График сохранён в /tmp/report_plot.png")

    df = extract_data()
    text = build_text(df)
    plot = build_plot(df)

    print_report(text, plot)

final_report_dag_task1 = final_report_dag_task1()
