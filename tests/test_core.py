import unittest
from datetime import datetime, timezone
from src.core import content_hash, query_for, watermark_iso
from src.configuration import read_config
import json
from pathlib import Path

class CoreTests(unittest.TestCase):
    def test_hash_order(self):
        self.assertEqual(content_hash('{"a":1,"b":2}'), content_hash('{"b":2,"a":1}'))
    def test_hash_changes(self):
        self.assertNotEqual(content_hash('{"a":[1,2]}'), content_hash('{"a":[2,1]}'))
    def test_bson_type(self):
        self.assertNotEqual(content_hash('{"a":{"$numberInt":"1"}}'), content_hash('{"a":{"$numberLong":"1"}}'))
    def test_initial(self):
        self.assertEqual(query_for('incremental','date',None), {})
    def test_full(self):
        self.assertEqual(query_for('full',None,'2026-01-01T00:00:00.000+00:00'), {})
    def test_strict_watermark(self):
        q=query_for('incremental','date','2026-01-02T00:00:00.000+00:00')
        self.assertEqual(q, {'date': {'$gt': datetime(2026,1,2,tzinfo=timezone.utc)}})
    def test_invalid_mode(self):
        with self.assertRaises(ValueError):
            query_for('invalid', 'date', None)
    def test_watermark_utc(self):
        self.assertEqual(watermark_iso(datetime(2026,1,1)), '2026-01-01T00:00:00.000+00:00')
        self.assertIsNone(watermark_iso('bad'))
    def test_config(self):
        root=Path(__file__).resolve().parents[1]
        cfg=read_config(root)
        self.assertEqual(len(cfg['collections']),6)
    def test_select_comments(self):
        root=Path(__file__).resolve().parents[1]
        cfg=read_config(root, selection='comments')
        self.assertEqual([c['collection'] for c in cfg['collections']], ['comments'])
        with self.assertRaises(ValueError):
            read_config(root, selection='absent')

if __name__ == '__main__': unittest.main()
