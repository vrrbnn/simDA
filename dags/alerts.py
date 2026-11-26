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

"""Учебный мониторинг: сравнение 15-минутных метрик с тем же интервалом вчера. Вывод в логи Airflow."""


connection = get_connection()

THRESHOLDS = {
    'feed_active_users': 0.20,
    'msg_active_users': 0.25,
    'views': 0.25,
    'likes': 0.30,
    'ctr': 0.30,
    'msgs_sent': 0.30
}

def get_data():
    # 1. Данные из ленты
    q_feed = f"""
    SELECT
        toStartOfFifteenMinutes(time) AS ts,
        uniqExact(user_id) AS feed_active_users,
        countIf(action = 'view') AS views,
        countIf(action = 'like') AS likes,
        likes / nullIf(views, 0) AS ctr
    FROM {source_database()}.feed_actions
    WHERE ts >= today() - 1 AND ts < toStartOfFifteenMinutes(now())
    GROUP BY ts
    ORDER BY ts
    """
    df_feed = ph.read_clickhouse(q_feed, connection=connection)

    # 2. Данные из мессенджера
    q_msg = f"""
    SELECT
        toStartOfFifteenMinutes(time) AS ts,
        uniqExact(user_id) AS msg_active_users,
        count() AS msgs_sent
    FROM {source_database()}.message_actions
    WHERE ts >= today() - 1 AND ts < toStartOfFifteenMinutes(now())
    GROUP BY ts
    ORDER BY ts
    """
    df_msg = ph.read_clickhouse(q_msg, connection=connection)

    # Объединяем таблицы по времени
    df = pd.merge(df_feed, df_msg, on='ts', how='outer')
    # Preserve gaps: no source interval must not be turned into zero.
    # check_anomaly handles missing comparisons explicitly.

    df['ts'] = pd.to_datetime(df['ts'])

    return df

def check_anomaly(df, metric, threshold):
    """
    Проверяет метрику на аномальность:
    - сравнивает текущее значение с таким же 15-минутным интервалом днём ранее
    - если отклонение > threshold, возвращает True, иначе False
    """
    if df.empty:
        return None, None, None
    current_ts = df['ts'].max()
    day_ago_ts = current_ts - timedelta(days=1)
    current_rows = df.loc[df['ts'] == current_ts, metric]
    previous_rows = df.loc[df['ts'] == day_ago_ts, metric]
    if current_rows.empty or previous_rows.empty:
        # Missing data is not the same as a genuine zero metric.
        return None, None, None
    current_value = current_rows.iloc[0]
    previous_value = previous_rows.iloc[0]
    if pd.isna(current_value) or pd.isna(previous_value):
        return None, None, None
    if previous_value == 0:
        if current_value == 0:
            return False, current_value, 0.0
        return True, current_value, float('inf')
    diff = abs(current_value / previous_value - 1)
    return diff > threshold, current_value, diff


def plot_metric(df, metric):
    """Строит график метрики за последние 24 часа и возвращает base64 строку"""
    plt.switch_backend('Agg')
    sns.set_style("whitegrid")
    plt.figure(figsize=(12, 6))

    df_sorted = df.sort_values('ts')

    sns.lineplot(data=df_sorted, x='ts', y=metric, marker='o', label=metric)

    # Отмечаем текущее время вертикальной линией
    max_ts = df_sorted['ts'].max()
    plt.axvline(x=max_ts, color='red', linestyle='--', label='сейчас')

    plt.title(f'Динамика метрики: {metric}')
    plt.xlabel('Время')
    plt.ylabel(metric)
    plt.xticks(rotation=45)
    plt.legend()
    plt.tight_layout()

    plot_object = io.BytesIO()
    plt.savefig(plot_object, format='png')
    plot_object.seek(0)
    plt.close()

    base64_str = base64.b64encode(plot_object.getvalue()).decode('utf-8')
    return base64_str

def print_alert(metric, current_value, diff, threshold):
    msg = (
        f"Обнаружена аномалия!\n"
        f"Метрика: {metric}\n"
        f"Текущее значение: {current_value:,.2f}\n"
        f"Отклонение от вчера: {diff:.2%}\n"
        f"Порог: {threshold:.0%}\n"
    )
    print(msg)


default_args = {
    'owner': 'vrrbnn',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2026, 7, 5),
}

schedule_interval = '*/15 * * * *'  # каждые 15 минут

@dag(
    default_args=default_args,
    schedule_interval=schedule_interval,
    catchup=False
)
def final_alert_system_dag():

    @task
    def extract_data():
        """Загружает данные за последние 2 дня с 15-минутной агрегацией"""
        df = get_data()
        return df.to_dict(orient='records')

    @task
    def analyze_metrics(data_dict):
        """Проверяет все метрики на аномалии"""
        df = pd.DataFrame(data_dict)
        alerts = []

        for metric, threshold in THRESHOLDS.items():
            is_alert, current_value, diff = check_anomaly(df, metric, threshold)
            if is_alert is None:
                print(f"Пропущена проверка {metric}: нет данных для сравнения")
                continue
            if is_alert:
                alerts.append({
                    'metric': metric,
                    'current_value': current_value,
                    'diff': diff,
                    'threshold': threshold
                })

        # Если есть аномалии — строим графики для них
        if alerts:
            for alert in alerts:
                metric = alert['metric']
                base64_img = plot_metric(df, metric)
                alert['image_base64'] = base64_img

        return alerts

    @task
    def send_alerts(alerts):
        """Печатает алерты в логи и выводит base64 графики"""
        if not alerts:
            print("Нет алертов; пропущенные проверки указаны в логах предыдущей задачи")
            return

        for alert in alerts:
            print_alert(
                alert['metric'],
                alert['current_value'],
                alert['diff'],
                alert['threshold']
            )

            if 'image_base64' in alert:
                print("График метрики:")
                print(f"data:image/png;base64,{alert['image_base64']}")

    data = extract_data()
    alerts = analyze_metrics(data)
    send_alerts(alerts)

final_alert_system_dag = final_alert_system_dag()
