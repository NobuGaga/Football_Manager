from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ai_strategies import available_ai_strategies
from backtest import Backtester
from database import Database
from importers import FeatureImporter, FixtureImporter, ResultImporter
from predictor import FootballPredictor
from reporter import ReportGenerator
from utils import normalize_score, parse_datetime


class PipelineTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.db = self.root / "football.db"
        self.fixture_file = self.root / "fixtures.json"
        self.fixture_file.write_text(json.dumps([{
            "竞彩编号": "周日001", "联赛": "测试联赛", "主队": "主队A", "客队": "客队B",
            "开赛时间": "2099-10-25 18:00", "让球": "0", "主胜": 2.0, "平局": 3.4, "客胜": 3.8,
        }], ensure_ascii=False), encoding="utf-8")
        FixtureImporter(self.db).import_file(self.fixture_file)

    def tearDown(self):
        self.temp.cleanup()

    def test_snapshot_is_immutable_and_duplicate_is_not_inserted(self):
        result = FixtureImporter(self.db).import_file(self.fixture_file)
        self.assertEqual(result["unchanged"], 1)
        with Database(self.db).connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM fixtures").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM fixture_snapshots").fetchone()[0], 1)

    def test_cross_day_postponement_reuses_fixture_and_keeps_snapshots(self):
        row = json.loads(self.fixture_file.read_text(encoding="utf-8"))[0]
        row["比赛日期"] = "2099-10-26"
        row["开赛时间"] = "2099-10-26 02:00"
        row["比赛状态"] = "postponed"
        postponed = self.root / "postponed.json"
        postponed.write_text(json.dumps([row], ensure_ascii=False), encoding="utf-8")
        FixtureImporter(self.db).import_file(postponed)
        with Database(self.db).connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM fixtures").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT match_date FROM fixtures").fetchone()[0], "2099-10-26")
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM fixture_snapshots").fetchone()[0], 2)

    def test_prediction_probabilities_and_refresh_versions(self):
        predictor = FootballPredictor(self.db)
        predictions = predictor.predict_all(as_of="2099-10-24T08:00:00+00:00")
        self.assertEqual(len(predictions), 1)
        prediction = predictions[0]
        self.assertEqual(prediction["ai_model"], "kimi")
        self.assertEqual(prediction["strategy_category"], "稳健概率")
        self.assertEqual(prediction["analysis"]["strategy_document"], "rules/strategies/kimi.md")
        self.assertAlmostEqual(prediction["probability_home"] + prediction["probability_draw"] +
                               prediction["probability_away"], 1.0, places=7)
        self.assertEqual(len(prediction["top_scores"]), 5)
        self.assertEqual(predictor.predict_all(as_of="2099-10-24T08:00:00+00:00"), [])
        predictor.predict_all(refresh=True, as_of="2099-10-24T09:00:00+00:00")
        other = FootballPredictor(self.db, ai_model="chatgpt").predict_all(as_of="2099-10-24T09:00:00+00:00")
        self.assertEqual(other[0]["strategy_category"], "市场对照")
        with Database(self.db).connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM predictions").fetchone()[0], 3)
            self.assertEqual(conn.execute("SELECT COUNT(DISTINCT ai_model) FROM predictions").fetchone()[0], 2)
        paths = ReportGenerator(self.db, self.root / "reports").generate_daily_report("2099-10-25")
        report = json.loads(Path(paths["json"]).read_text(encoding="utf-8"))
        self.assertEqual(report["match_count"], 1)
        self.assertEqual(report["prediction_count"], 2)
        self.assertEqual(report["ai_models"], ["chatgpt", "kimi"])

    def test_available_ai_strategies_have_distinct_categories(self):
        strategies = available_ai_strategies()
        self.assertEqual({item["ai_model"] for item in strategies}, {"kimi", "chatgpt", "claude", "gemini"})
        self.assertEqual(len({item["strategy_id"] for item in strategies}), 4)
        self.assertEqual(len({item["strategy_category"] for item in strategies}), 4)
        self.assertTrue(all(len(item["document_sha256"]) == 64 for item in strategies))

    def test_future_features_are_excluded(self):
        feature_file = self.root / "features.json"
        feature_file.write_text(json.dumps([{
            "fixture_key": self._key(), "as_of": "2099-10-25T09:30:00+00:00",
            "home_recent_goals_avg": 3.0, "home_recent_conceded_avg": 0.4,
            "away_recent_goals_avg": 0.2, "away_recent_conceded_avg": 3.0,
        }]), encoding="utf-8")
        FeatureImporter(self.db).import_file(feature_file)
        prediction = FootballPredictor(self.db).predict_all(as_of="2099-10-25T09:00:00+00:00")[0]
        self.assertEqual(prediction["analysis"]["method"], "odds_only_fallback")

    def test_removed_inputs_are_ignored(self):
        feature_file = self.root / "features.json"
        feature_file.write_text(json.dumps([{
            "fixture_key": self._key(), "as_of": "2099-10-24T07:00:00+00:00",
            "home_xg": 9.0, "home_xga": 9.0, "away_xg": 0.1, "away_xga": 0.1,
            "expected_home_goals": 9.0, "expected_away_goals": 0.1,
            "home_attack": 9.0, "home_defense": 9.0, "away_attack": 0.1, "away_defense": 0.1,
            "lineups": {"home": "ignored"},
            "home_recent_goals_avg": 1.8, "home_recent_conceded_avg": 1.2,
            "away_recent_goals_avg": 0.8, "away_recent_conceded_avg": 1.4,
        }]), encoding="utf-8")
        result = FeatureImporter(self.db).import_file(feature_file)
        self.assertEqual(result["errors"], [])
        with Database(self.db).connect() as conn:
            row = conn.execute("SELECT feature_set_json,completeness FROM match_features").fetchone()
            features = json.loads(row["feature_set_json"])
            removed = {
                "home_xg", "home_xga", "away_xg", "away_xga",
                "expected_home_goals", "expected_away_goals",
                "home_attack", "home_defense", "away_attack", "away_defense", "lineups",
            }
            self.assertFalse(removed & features.keys())
            self.assertEqual(row["completeness"], 0.4444)
        prediction = FootballPredictor(self.db).predict_all(as_of="2099-10-24T08:00:00+00:00")[0]
        self.assertEqual(prediction["model_version"], "poisson-dc-v4")
        self.assertEqual(prediction["analysis"]["method"], "recent_goal_averages")
        self.assertAlmostEqual(prediction["expected_home_goals"], 1.6)
        self.assertAlmostEqual(prediction["expected_away_goals"], 1.0)

    def test_recent_features_results_report_and_backtest(self):
        feature_file = self.root / "features.json"
        feature_file.write_text(json.dumps([{
            "fixture_key": self._key(), "as_of": "2099-10-24T07:00:00+00:00",
            "home_recent_goals_avg": 1.6, "home_recent_conceded_avg": 1.1,
            "away_recent_goals_avg": 0.7, "away_recent_conceded_avg": 2.0,
            "injuries": [], "recent_form": {"home": "WWDL"},
        }], ensure_ascii=False), encoding="utf-8")
        FeatureImporter(self.db).import_file(feature_file)
        prediction = FootballPredictor(self.db).predict_all(as_of="2099-10-24T08:00:00+00:00")[0]
        self.assertEqual(prediction["analysis"]["method"], "recent_goal_averages")
        self.assertAlmostEqual(prediction["expected_home_goals"], 1.8)
        self.assertAlmostEqual(prediction["expected_away_goals"], 0.9)
        paths = ReportGenerator(self.db, self.root / "reports").generate_daily_report("2099-10-25")
        for path in paths.values():
            self.assertTrue(Path(path).exists())
        report = json.loads(Path(paths["json"]).read_text(encoding="utf-8"))
        self.assertEqual(report["match_count"], 1)
        self.assertIn("post_match", report["matches"][0])
        result_file = self.root / "results.json"
        result_file.write_text(json.dumps([{
            "fixture_key": self._key(), "实际比分": "01:00", "复盘备注": "测试复盘",
        }]), encoding="utf-8")
        ResultImporter(self.db).import_file(result_file)
        metrics = Backtester(self.db).evaluate(FootballPredictor.MODEL_VERSION)
        self.assertEqual(metrics["eligible_predictions"], 1)
        self.assertIn("log_loss", metrics["metrics"]["测试联赛"])
        self.assertEqual(len(metrics["calibration"]), 10)

    def test_legacy_matches_are_migrated_without_inventing_probabilities(self):
        legacy = self.root / "legacy.db"
        conn = sqlite3.connect(legacy)
        conn.execute("CREATE TABLE matches(id INTEGER PRIMARY KEY,match_code TEXT,league TEXT,home_team TEXT,away_team TEXT,match_time DATETIME,handicap TEXT,odds_home REAL,odds_draw REAL,odds_away REAL,odds_handicap_home REAL,odds_handicap_draw REAL,odds_handicap_away REAL,prediction_1 TEXT,prediction_2 TEXT,prediction_3 TEXT,actual_result TEXT,match_status TEXT,is_upset INTEGER,hit_prediction INTEGER,created_at TEXT,updated_at TEXT)")
        conn.execute("INSERT INTO matches VALUES(1,'旧001','旧联赛','甲','乙','2026-01-01 10:00:00','0',2,3,4,0,0,0,'1:0','1:1','0:0','1:0','finished',0,1,'2026-01-01','2026-01-01')")
        conn.commit()
        conn.close()
        Database(legacy).initialize()
        with Database(legacy).connect() as migrated:
            self.assertEqual(migrated.execute("SELECT COUNT(*) FROM fixtures").fetchone()[0], 1)
            self.assertEqual(migrated.execute("SELECT COUNT(*) FROM results").fetchone()[0], 1)
            self.assertEqual(migrated.execute("SELECT COUNT(*) FROM predictions").fetchone()[0], 0)
            self.assertEqual(migrated.execute("SELECT business_date FROM fixtures").fetchone()[0], "2026-01-01")

    def test_existing_prediction_table_is_classified_as_kimi(self):
        legacy = self.root / "old-predictions.db"
        conn = sqlite3.connect(legacy)
        conn.execute("CREATE TABLE predictions(id INTEGER PRIMARY KEY,fixture_key TEXT,model_version TEXT,predicted_at TEXT)")
        conn.execute("INSERT INTO predictions VALUES(1,'old-fixture','poisson-dc-v1','2026-11-08T00:00:00+00:00')")
        conn.commit()
        conn.close()
        Database(legacy).initialize()
        with Database(legacy).connect() as migrated:
            row = migrated.execute("SELECT ai_model,strategy_id,strategy_category FROM predictions").fetchone()
            self.assertEqual(tuple(row), ("kimi", "kimi-probability-v1", "稳健概率"))
            self.assertEqual(migrated.execute("SELECT value FROM metadata WHERE key='schema_version'").fetchone()[0], "5")

    def _key(self):
        with Database(self.db).connect() as conn:
            return conn.execute("SELECT fixture_key FROM fixtures").fetchone()[0]


class ParsingTest(unittest.TestCase):
    def test_timezone_and_score(self):
        value, _ = parse_datetime("2099-10-25 18:00", tz_name="Asia/Shanghai")
        self.assertEqual(value, "2099-10-25T10:00:00+00:00")
        self.assertEqual(normalize_score("01:02"), "1:2")


if __name__ == "__main__":
    unittest.main()
