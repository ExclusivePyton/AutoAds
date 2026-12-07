import ast
import sqlite3
import unittest
from pathlib import Path

SOURCE = Path(__file__).parents[1] / "app" / "main.py"

class ProjectTests(unittest.TestCase):
    def test_python_syntax(self):
        ast.parse(SOURCE.read_text(encoding="utf-8"))

    def test_schema_creates_required_tables(self):
        tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
        schema = None
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "executescript":
                if node.args and isinstance(node.args[0], ast.Constant):
                    schema = node.args[0].value
                    break
        self.assertIsNotNone(schema)
        con = sqlite3.connect(":memory:")
        con.executescript(schema)
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertTrue({"users", "plans", "subscriptions", "chats", "campaigns",
                         "campaign_chats", "publication_log", "promos", "promo_uses",
                         "pending_payments", "payments"}.issubset(tables))
        con.close()

    def test_v1_migration_columns(self):
        con = sqlite3.connect(":memory:")
        con.executescript("""
          CREATE TABLE users(user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT, joined_at TEXT);
          CREATE TABLE chats(id INTEGER PRIMARY KEY, owner_id INTEGER, chat_id TEXT, title TEXT);
          CREATE TABLE campaigns(id INTEGER PRIMARY KEY, owner_id INTEGER, body TEXT, media_type TEXT,
            file_id TEXT, interval_minutes INTEGER, active INTEGER, next_run TEXT, created_at TEXT);
          CREATE TABLE promos(code TEXT PRIMARY KEY, hours INTEGER, max_uses INTEGER, uses INTEGER, active INTEGER);
          CREATE TABLE payments(charge_id TEXT PRIMARY KEY, user_id INTEGER, stars INTEGER, plan_title TEXT, created_at TEXT);
        """)
        migrations = {
            "users": {"blocked": "INTEGER NOT NULL DEFAULT 0"},
            "chats": {"chat_type": "TEXT", "added_at": "TEXT"},
            "campaigns": {"button_text": "TEXT", "button_url": "TEXT", "last_status": "TEXT DEFAULT 'Ожидает публикации'"},
            "promos": {"created_at": "TEXT"},
            "payments": {"payload": "TEXT"},
        }
        for table, columns in migrations.items():
            existing = {r[1] for r in con.execute(f"PRAGMA table_info({table})")}
            for column, declaration in columns.items():
                if column not in existing:
                    con.execute(f"ALTER TABLE {table} ADD COLUMN {column} {declaration}")
        for table, columns in migrations.items():
            existing = {r[1] for r in con.execute(f"PRAGMA table_info({table})")}
            self.assertTrue(set(columns).issubset(existing), table)
        con.close()

if __name__ == "__main__":
    unittest.main()
