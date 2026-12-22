"""Offline smoke checks, fixture reference calculation and Lambda mock tests.
Does NOT execute Spark, Glue, Athena or call live AWS/Google endpoints."""
import ast
import json
import pathlib
import sys
import types
import unittest
import importlib.util
from unittest.mock import patch, MagicMock

ROOT = pathlib.Path(__file__).resolve().parents[1]


class ProjectTests(unittest.TestCase):
    def test_syntax_and_json(self):
        for path in ROOT.rglob("*.py"):
            ast.parse(path.read_text(), filename=str(path))
        for path in ROOT.rglob("*.json"):
            json.loads(path.read_text())

    def test_reference_fixture(self):
        expected = json.loads((ROOT/"expected/fixture_results.json").read_text())
        seen = set()
        counts = []
        authors, categories, publishers = set(), set(), set()
        ratings = 0
        for path in sorted((ROOT/"data/bronze").rglob("books.json")):
            batch_seen = set()
            raw = json.loads(path.read_text())["items"]
            invalid = within = against = new = a = c = 0
            for book in raw:
                ident = book.get("id", "").strip()
                info = book.get("volumeInfo", {})
                if not ident or not info.get("title", "").strip():
                    invalid += 1
                    continue
                if ident in batch_seen:
                    within += 1
                    continue
                batch_seen.add(ident)
                if ident in seen:
                    against += 1
                    continue
                seen.add(ident)
                new += 1
                names = {x.strip() for x in info.get("authors", []) if x.strip()}
                cats = {x.strip() for x in info.get("categories", []) if x.strip()}
                a += len(names)
                c += len(cats)
                authors.update(names)
                categories.update(cats)
                publishers.add(info["publisher"])
                ratings += info["ratingsCount"]
            counts.append(dict(ingestion_date=path.parent.name.split("=")[1],
                input_records=len(raw), invalid_records=invalid,
                duplicates_within_batch=within, duplicates_against_silver=against,
                new_books=new, book_authors=a, book_categories=c,
                total_duplicates=within+against, cumulative_books=len(seen)))
        self.assertEqual(counts, expected["daily"])
        self.assertEqual(len(seen), expected["total_books"])
        self.assertEqual(sum(d["book_authors"] for d in counts), expected["total_author_rows"])
        self.assertEqual(sum(d["book_categories"] for d in counts), expected["total_category_rows"])
        self.assertEqual(len(authors), expected["total_authors"])
        self.assertEqual(len(categories), expected["total_categories"])
        self.assertEqual(len(publishers), expected["total_publishers"])
        self.assertEqual(ratings, expected["total_ratings_count"])

    def test_lambda_mock(self):
        mock_s3 = MagicMock()
        boto = types.ModuleType("boto3")
        boto.client = lambda service: mock_s3
        botocore = types.ModuleType("botocore")
        exceptions = types.ModuleType("botocore.exceptions")
        class FakeClientError(Exception):
            def __init__(self):
                self.response = {"Error":{"Code":"PreconditionFailed"}}
        exceptions.ClientError = FakeClientError
        mods = {"boto3":boto,"botocore":botocore,"botocore.exceptions":exceptions}
        env = {"BUCKET_NAME":"test-only","PIPELINE_START_DATE":"2026-12-22",
               "GOOGLE_BOOKS_API_KEY":"fake","MAX_RESULTS":"20"}
        with patch.dict(sys.modules, mods), patch.dict("os.environ", env):
            spec = importlib.util.spec_from_file_location(
                "lambda_under_test", ROOT/"scripts/lambda_function.py")
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            with patch.object(mod, "urlopen") as fetch:
                fetch.return_value.__enter__.return_value.read.return_value = (
                    b'{"kind":"books#volumes","totalItems":100,"items":[{}]}')
                for offset, day in [(0,22),(20,23),(40,24)]:
                    result = mod.lambda_handler(
                        {"scheduled_time":f"2026-12-{day}T03:30:00Z"}, None)
                    self.assertEqual(result["start_index"], offset)
                    self.assertIn(f"startIndex={offset}", fetch.call_args.args[0])
                    self.assertEqual(mock_s3.put_object.call_args.kwargs["IfNoneMatch"],"*")
                mock_s3.put_object.side_effect = FakeClientError()
                self.assertEqual(mod.lambda_handler(
                    {"scheduled_time":"2026-12-24T03:30:00Z"},None)["status"],"ALREADY_EXISTS")
                self.assertEqual(mod.lambda_handler(
                    {"scheduled_time":"2026-12-25T03:30:00Z"},None)["status"],"OUTSIDE_DEMO_WINDOW")


if __name__ == "__main__":
    unittest.main(verbosity=2)
