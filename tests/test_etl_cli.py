"""
Tests for ETL CLI helpers (especially GenAI JSONL export from Postgres to S3).
"""

from datetime import datetime
import sys
try:
    from unittest.mock import patch, MagicMock  # Python 3
except ImportError:
    from mock import patch, MagicMock  # Python 2 fallback

import pandas as pd

from pipelines.etl_cli import export_genai_to_s3_from_db


class TestExportGenaiToS3FromDb:
    """Test end-to-end helper that exports GenAI JSONL from Postgres to S3."""

    @patch("pipelines.etl_cli.export_to_s3_jsonl")
    @patch("pipelines.etl_cli.transform_news")
    @patch("pipelines.etl_cli.get_settings")
    def test_export_uses_partitioned_format_jsonl_path(
        self,
        mock_get_settings,
        mock_transform_news,
        mock_export_to_s3_jsonl,
    ):
        # Arrange: minimal transformed DataFrame
        df = pd.DataFrame(
            [
                {
                    "id": "1",
                    "headline": "H",
                    "summary": "S",
                    "cleaned_text": "Body",
                }
            ]
        )
        mock_transform_news.return_value = df

        settings = MagicMock()
        settings.aws.default_bucket = "test-bucket"
        mock_get_settings.return_value = settings

        mock_export_to_s3_jsonl.return_value = (
            "s3://test-bucket/news/transformed/crypto/agentic=true/"
            "year=2026/month=03/day=17/format=jsonl/news_transformed_y2026_m03_d17.jsonl"
        )

        # Act
        uris = export_genai_to_s3_from_db(date="2026-01-27")

        # Assert
        assert uris == [mock_export_to_s3_jsonl.return_value]

        # Inspect call to export_to_s3_jsonl to verify prefix structure
        args, kwargs = mock_export_to_s3_jsonl.call_args
        # Signature: (df, bucket_name, prefix_path, file_name, include_embeddings=False)
        prefix_path = kwargs.get("prefix_path") or args[2]

        assert prefix_path.startswith("news/transformed/crypto/agentic=true/")
        # Should partition by the requested date (2026-01-27)
        assert "year=2026" in prefix_path
        assert "month=01" in prefix_path
        assert "day=27" in prefix_path
        assert "format=jsonl" in prefix_path


class TestTransformNewsAgenticCommand:
    """`transform-news-agentic` is the command the Airflow task `agentic_transform_news` runs."""

    ARGV = [
        "etl_cli", "transform-news-agentic",
        "--since", "2026-12-28", "--until", "2026-12-29", "--max-rows", "50", "--upload-s3",
    ]

    def test_arguments_reach_the_batch_step(self, capsys):
        from pipelines import etl_cli
        from pipelines.agentic_news import AgenticNewsResult

        result = AgenticNewsResult(in_window=7, already_enriched=4, pending=3, attempted=2, succeeded=2, saved=2)
        with patch("pipelines.agentic_news.run_agentic_news_etl", return_value=result) as run, \
                patch.object(sys, "argv", self.ARGV):
            assert etl_cli.main() == 0

        run.assert_called_once_with(
            since="2026-12-28", until="2026-12-29", date=None, max_rows=50, save_every=25,
            reprocess=False, upload_s3=True, provider=None,
        )
        # the outcome is printed, because the image shows no INFO logs in the Airflow task log
        assert (
            "Agentic transform: 7 articles in window, 4 already enriched, 2 sent to the LLM, "
            "2 saved, 0 failed, 1 left for the next run"
        ) in capsys.readouterr().out

    def test_a_failed_run_gives_a_non_zero_exit_code(self):
        from pipelines import etl_cli

        with patch("pipelines.agentic_news.run_agentic_news_etl", side_effect=RuntimeError("All 3 LLM calls failed")), \
                patch.object(sys, "argv", self.ARGV):
            assert etl_cli.main() == 1

