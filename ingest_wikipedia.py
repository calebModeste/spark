"""Ingest up to five French Wikipedia articles into Parquet with Spark."""

import argparse
import json
import os
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

API_URL = "https://fr.wikipedia.org/w/api.php"
MAX_PAGES = 5
USER_AGENT = "SparkWikiIngestion/1.0 (educational project)"


def fetch_article(requested_title):
    """Fetch one article's plain-text extract from the French Wikipedia API."""
    params = {
        "action": "query",
        "prop": "extracts",
        "explaintext": "1",
        "redirects": "1",
        "format": "json",
        "formatversion": "2",
        "titles": requested_title,
    }
    query = "&".join(
        "{}={}".format(quote(key), quote(value))
        for key, value in params.items()
    )
    request = Request(
        "{}?{}".format(API_URL, query),
        headers={"User-Agent": USER_AGENT},
    )

    try:
        with urlopen(request, timeout=30) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except (HTTPError, URLError, TimeoutError) as error:
        raise RuntimeError(
            "Could not fetch Wikipedia page {!r}: {}".format(requested_title, error)
        ) from error
    except json.JSONDecodeError as error:
        raise RuntimeError(
            "Wikipedia returned invalid JSON for {!r}".format(requested_title)
        ) from error

    pages = payload.get("query", {}).get("pages", [])
    if not pages or pages[0].get("missing"):
        raise ValueError("Wikipedia page {!r} was not found".format(requested_title))

    page = pages[0]
    title = page.get("title")
    page_id = page.get("pageid")
    text = page.get("extract")
    if not title or page_id is None or text is None:
        raise RuntimeError(
            "Wikipedia returned incomplete article data for {!r}".format(
                requested_title
            )
        )

    encoded_title = quote(title.replace(" ", "_"), safe="")
    return {
        "requested_title": requested_title,
        "title": title,
        "page_id": page_id,
        "text": text,
        "source_url": "https://fr.wikipedia.org/wiki/{}".format(encoded_title),
        "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
    }


def parse_args():
    parser = argparse.ArgumentParser(
        description="Ingest up to five French Wikipedia articles into Parquet."
    )
    parser.add_argument(
        "--titles",
        nargs="+",
        required=True,
        help="Article titles (between 1 and 5), for example --titles Paris Lyon",
    )
    parser.add_argument(
        "--output",
        default="data/bronze/wikipedia_pages",
        help="Destination directory for the Parquet dataset",
    )
    parser.add_argument(
        "--master",
        default=os.environ.get("SPARK_MASTER_URL"),
        help="Spark Standalone URL; defaults to SPARK_MASTER_URL",
    )
    args = parser.parse_args()

    titles = [title.strip() for title in args.titles]
    if not titles or any(not title for title in titles):
        parser.error("Provide at least one non-empty article title")
    if len(titles) > MAX_PAGES:
        parser.error("At most {} article titles are allowed".format(MAX_PAGES))
    if len(set(title.casefold() for title in titles)) != len(titles):
        parser.error("Duplicate article titles are not allowed")
    if not args.master:
        parser.error(
            "Set SPARK_MASTER_URL or pass --master spark://<host>:7077"
        )
    args.titles = titles
    return args


def main():
    args = parse_args()

    from pyspark.sql import SparkSession
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    schema = StructType(
        [
            StructField("requested_title", StringType(), nullable=False),
            StructField("title", StringType(), nullable=False),
            StructField("page_id", LongType(), nullable=False),
            StructField("text", StringType(), nullable=False),
            StructField("source_url", StringType(), nullable=False),
            StructField("ingested_at_utc", StringType(), nullable=False),
        ]
    )
    spark = (
        SparkSession.builder.appName("FrenchWikipediaArticleIngestion")
        .master(args.master)
        .getOrCreate()
    )
    try:
        records = [fetch_article(title) for title in args.titles]
        dataframe = spark.createDataFrame(records, schema=schema)
        dataframe.write.mode("errorifexists").parquet(args.output)
    finally:
        spark.stop()

    print(
        "Ingested {} article(s) into {}".format(len(records), args.output)
    )


if __name__ == "__main__":
    main()
