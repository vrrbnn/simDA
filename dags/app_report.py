from portfolio_config import get_connection, source_database, output_table
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
import io
import base64
import pandahouse as ph
from airflow.decorators import dag, task

def get_full_data():
    connection = get_connection()

    # 1. Лента
    q_feed = f"""
    SELECT
        toDate(time) AS event_date,
        COUNT(DISTINCT user_id) AS feed_dau,
        SUM(action = 'view') AS views,
        SUM(action = 'like') AS likes,
        SUM(action = 'like') / nullIf(SUM(action = 'view'), 0) AS CTR
    FROM {source_database()}.feed_actions
    WHERE event_date BETWEEN today() - 7 AND yesterday()
    GROUP BY event_date
    ORDER BY event_date
    """

    # 2. Мессенджер
    q_msg = f"""
    SELECT
        toDate(time) AS event_date,
        COUNT(DISTINCT user_id) AS msg_dau,
        COUNT(DISTINCT receiver_id) AS msg_receivers,
        COUNT(DISTINCT user_id) AS msg_senders,
        COUNT(*) AS msg_sent
    FROM {source_database()}.message_actions
    WHERE event_date BETWEEN today() - 7 AND yesterday()
    GROUP BY event_date
    ORDER BY event_date
    """

    # 3. Общий DAU (уникальные пользователи в любом сервисе)
    q_total_dau = f"""
    SELECT
        event_date,
        COUNT(DISTINCT user_id) AS total_dau
    FROM (
        SELECT toDate(time) AS event_date, user_id
        FROM {source_database()}.feed_actions
        WHERE event_date BETWEEN today() - 7 AND yesterday()
        UNION ALL
        SELECT toDate(time) AS event_date, user_id
        FROM {source_database()}.message_actions
        WHERE event_date BETWEEN today() - 7 AND yesterday()
    )
    GROUP BY event_date
    ORDER BY event_date
    """

    df_feed = ph.read_clickhouse(q_feed, connection=connection)
    df_msg  = ph.read_clickhouse(q_msg, connection=connection)
    df_total_dau = ph.read_clickhouse(q_total_dau, connection=connection)

    # Объединяем всё в один датафрейм
    df = pd.merge(df_feed, df_msg, on='event_date', how='outer')
    df = pd.merge(df, df_total_dau, on='event_date', how='outer')
    df.fillna(0, inplace=True)

    return df

#ФУНКЦИЯ ДЛЯ ТЕКСТА
def create_text_full(df):
    yesterday_date = (datetime.now() - timedelta(days=1)).date()
    yesterday = df[pd.to_datetime(df['event_date']).dt.date == yesterday_date]
    if yesterday.empty:
        return f"Нет данных за {yesterday_date}."

    row = yesterday.iloc[0]
    msg = (
        f"Отчёт по приложению за {row.event_date}\n"
        f"Общий DAU: {row.total_dau:,.0f}\n"
        f"Лента:\n"
        f"  DAU: {row.feed_dau:,.0f}\n"
        f"  Просмотры: {row.views:,.0f}\n"
        f"  Лайки: {row.likes:,.0f}\n"
        f"  CTR: {row.CTR:.2%}\n"
        f"Мессенджер:\n"
        f"  DAU: {row.msg_dau:,.0f}\n"
        f"  Отправлено: {row.msg_sent:,.0f}\n"
        f"  Отправителей: {row.msg_senders:,.0f}\n"
        f"  Получателей: {row.msg_receivers:,.0f}\n"
    )
    return msg

#ФУНКЦИЯ ДЛЯ ГРАФИКА
def create_plot_full(df):
    fig, axes = plt.subplots(2, 2, figsize=(14, 10))
    sns.set_style("whitegrid")

    # 1. DAU: общий, лента, мессенджер
    axes[0, 0].plot(df.event_date, df.total_dau, marker='o', label='Общий DAU', linewidth=2)
    axes[0, 0].plot(df.event_date, df.feed_dau, marker='s', label='Лента')
    axes[0, 0].plot(df.event_date, df.msg_dau, marker='^', label='Мессенджер')
    axes[0, 0].set_title('DAU: общий, лента, мессенджер')
    axes[0, 0].legend()
    axes[0, 0].tick_params(axis='x', rotation=45)

    # 2. Лента: просмотры и лайки
    axes[0, 1].plot(df.event_date, df.views, marker='o', color='green', label='Просмотры')
    axes[0, 1].plot(df.event_date, df.likes, marker='o', color='orange', label='Лайки')
    axes[0, 1].set_title('Просмотры и лайки в ленте')
    axes[0, 1].legend()
    axes[0, 1].tick_params(axis='x', rotation=45)

    # 3. Мессенджер: отправленные и полученные сообщения
    axes[1, 0].plot(df.event_date, df.msg_sent, marker='o', color='blue', label='Отправлено')
    axes[1, 0].set_title('Отправленные сообщения')
    axes[1, 0].legend()
    axes[1, 0].tick_params(axis='x', rotation=45)

    # 4. CTR
    axes[1, 1].plot(df.event_date, df.CTR, marker='o', color='purple')
    axes[1, 1].set_title('CTR в ленте')
    axes[1, 1].tick_params(axis='x', rotation=45)

    plt.tight_layout()

    plot_object = io.BytesIO()
    plt.savefig(plot_object, format='png')
    plot_object.seek(0)
    plot_object.name = 'full_report_plot.png'
    plt.close()
    return plot_object

#DAG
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
     catchup=False,
     tags=['report', 'full_app'])
def final_report_dag_task2():

    @task
    def extract_data():
        return get_full_data()

    @task
    def build_text(df):
        return create_text_full(df)

    @task
    def build_plot(df):
        return create_plot_full(df)

    @task
    def print_report(text, plot):
        print(text)

        # График сохраняется в локальную файловую систему worker.
        with open('/tmp/full_report_plot.png', 'wb') as f:
            f.write(plot.getvalue())
        print("График сохранён в /tmp/full_report_plot.png")

        # Печатаем base64 для просмотра графика
        base64_str = base64.b64encode(plot.getvalue()).decode('utf-8')
        print("График в base64:")
        print(f"data:image/png;base64,{base64_str}")

    df = extract_data()
    text = build_text(df)
    plot = build_plot(df)

    print_report(text, plot)

final_report_dag_task2 = final_report_dag_task2()
