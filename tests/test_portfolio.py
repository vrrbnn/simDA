"""Offline regression checks; no Airflow imports, database calls, or task execution."""
import ast
from datetime import date, datetime, timedelta
from io import StringIO
import math
import os
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import portfolio_config as config


def load_functions(filename, names, **namespace):
    tree = ast.parse((ROOT / 'dags' / filename).read_text(encoding='utf-8'))
    functions = []
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name in names:
            node.decorator_list = []
            functions.append(node)
    module = ast.Module(body=functions, type_ignores=[])
    exec(compile(module, filename, 'exec'), namespace)
    return namespace


class AlertChecks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.func = staticmethod(load_functions(
            'alerts.py', ['check_anomaly'], pd=pd, timedelta=timedelta)['check_anomaly'])

    def frame(self, yesterday=100, current=130):
        return pd.DataFrame({'ts':pd.to_datetime(['2026-07-01 10:00','2026-07-02 10:00']),
                             'views':[yesterday,current]})

    def test_material_change_alerts(self):
        flag, value, diff = self.func(self.frame(), 'views', .25)
        self.assertTrue(flag)
        self.assertEqual(value,130)
        self.assertAlmostEqual(diff,.3)

    def test_small_change_is_not_alert(self):
        self.assertFalse(self.func(self.frame(100,110),'views',.25)[0])

    def test_missing_reference_is_skipped(self):
        self.assertEqual(self.func(self.frame().iloc[1:],'views',.25),(None,None,None))

    def test_empty_input_is_skipped(self):
        self.assertEqual(self.func(self.frame().iloc[0:0],'views',.25),(None,None,None))

    def test_missing_metric_is_not_a_real_zero(self):
        self.assertEqual(self.func(self.frame(float('nan'),100),'views',.25),(None,None,None))

    def test_zero_to_zero_is_not_alert(self):
        self.assertEqual(self.func(self.frame(0,0),'views',.25),(False,0,0.0))

    def test_zero_to_positive_has_infinite_relative_change(self):
        flag, value, diff = self.func(self.frame(0,5),'views',.25)
        self.assertTrue(flag)
        self.assertEqual(value,5)
        self.assertTrue(math.isinf(diff))


class ReportDates(unittest.TestCase):
    def test_yesterday_selected_for_all_supported_date_types(self):
        func=load_functions('feed_report.py',['create_text'],pd=pd,datetime=datetime,timedelta=timedelta)['create_text']
        yesterday=(datetime.now()-timedelta(days=1)).date()
        for value in [yesterday,str(yesterday),pd.Timestamp(yesterday)]:
            with self.subTest(type=type(value).__name__):
                frame=pd.DataFrame({'event_date':[value],'DAU':[120],'views':[1000],'likes':[250],'CTR':[.25]})
                result=func(frame)
                self.assertIn('DAU: 120',result)
                self.assertIn('25.00%',result)


class Configuration(unittest.TestCase):
    def test_database_rejects_sql_fragment(self):
        with patch.dict(os.environ,{'CLICKHOUSE_DATABASE':'db; DROP TABLE events'},clear=True):
            with self.assertRaises(ValueError):config.source_database()

    def test_output_table_must_be_qualified(self):
        with patch.dict(os.environ,{'CLICKHOUSE_OUTPUT_TABLE':'unqualified'},clear=True):
            with self.assertRaises(ValueError):config.output_table()

    def test_credentials_are_not_implicit(self):
        with patch.dict(os.environ,{},clear=True):
            with self.assertRaisesRegex(RuntimeError,'CLICKHOUSE_HOST'):config.get_connection()

    def test_write_requires_explicit_write_credentials(self):
        with patch.dict(os.environ,{'CLICKHOUSE_HOST':'https://example.invalid','CLICKHOUSE_USER':'reader','CLICKHOUSE_PASSWORD':'example'},clear=True):
            with self.assertRaisesRegex(RuntimeError,'CLICKHOUSE_WRITE_USER'):config.get_connection(write=True)


class EtlChecks(unittest.TestCase):
    def test_http_query_preserves_first_data_row_and_checks_status(self):
        calls={}
        class Response:
            text='user_id\tviews\n1\t4\n2\t8\n'
            def raise_for_status(self):calls['checked']=True
        def post(host,**kwargs):calls.update(kwargs);return Response()
        ns=load_functions('etl_pipeline.py',['ch_get_df'],pd=pd,StringIO=StringIO,
                          requests=SimpleNamespace(post=post),get_connection=lambda:{'host':'https://example.invalid','user':'x','password':'x'})
        result=ns['ch_get_df']('SELECT user_id, views FROM events')
        self.assertEqual(result['views'].tolist(),[4,8])
        self.assertTrue(calls['checked'])
        self.assertTrue(calls['data'].decode().endswith('FORMAT TSVWithNames'))
        self.assertEqual(calls['timeout'],60)
        self.assertNotIn('verify',calls)

    def test_all_slices_keep_totals_and_string_dimensions(self):
        ns=load_functions('etl_pipeline.py',['aggregate_by_os','aggregate_by_gender','aggregate_by_age'],pd=pd)
        frame=pd.DataFrame({'event_date':[date(2026,6,1)]*2,'os':['Android','unknown'],'gender':[1,-1],'age':[20,-1],
                            'views':[10,0],'likes':[2,0],'messages_received':[1,4],
                            'messages_sent':[3,0],'users_received':[1,2],'users_sent':[2,0]})
        for dim in ['os','gender','age']:
            result=ns['aggregate_by_'+dim](frame)
            self.assertEqual(result['messages_received'].sum(),5)
            self.assertEqual(result['views'].sum(),10)
            self.assertTrue(result['dimension_value'].map(type).eq(str).all())


if __name__=='__main__':unittest.main()
