import json
import os
import sys
import unittest
from unittest.mock import patch

import ingest_wikipedia


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False

    def read(self):
        return json.dumps(self.payload).encode("utf-8")


class FetchArticleTests(unittest.TestCase):
    @patch("ingest_wikipedia.urlopen")
    def test_fetches_plain_text_and_resolves_redirect(self, urlopen):
        urlopen.return_value = FakeResponse(
            {
                "query": {
                    "pages": [
                        {
                            "pageid": 123,
                            "title": "Paris",
                            "extract": "Texte de l'article",
                        }
                    ]
                }
            }
        )

        article = ingest_wikipedia.fetch_article("paris")

        self.assertEqual(article["requested_title"], "paris")
        self.assertEqual(article["title"], "Paris")
        self.assertEqual(article["page_id"], 123)
        self.assertEqual(article["text"], "Texte de l'article")
        self.assertEqual(article["source_url"], "https://fr.wikipedia.org/wiki/Paris")
        self.assertTrue(article["ingested_at_utc"].endswith("+00:00"))
        request = urlopen.call_args.args[0]
        self.assertIsNotNone(request.get_header("User-agent"))

    @patch("ingest_wikipedia.urlopen")
    def test_missing_article_fails_explicitly(self, urlopen):
        urlopen.return_value = FakeResponse(
            {"query": {"pages": [{"missing": True, "title": "Not found"}]}}
        )

        with self.assertRaisesRegex(ValueError, "was not found"):
            ingest_wikipedia.fetch_article("Not found")

    @patch.dict(os.environ, {"SPARK_MASTER_URL": "spark://master:7077"})
    @patch.object(
        sys,
        "argv",
        [
            "ingest_wikipedia.py",
            "--titles",
            "one",
            "two",
            "three",
            "four",
            "five",
            "six",
        ],
    )
    def test_rejects_more_than_five_titles(self):
        with self.assertRaises(SystemExit) as error:
            ingest_wikipedia.parse_args()

        self.assertEqual(error.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
