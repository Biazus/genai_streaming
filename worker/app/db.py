import sqlite3
import os

SQLITE_PATH = os.getenv("SQLITE_PATH", "/data/sqlite/genai.db")

def save_conversation(request_id: str, prompt: str, model: str, response: str, status: str = "completed"):
    conn = sqlite3.connect(SQLITE_PATH)
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS conversations (
            request_id TEXT PRIMARY KEY,
            prompt TEXT NOT NULL,
            model TEXT NOT NULL,
            response TEXT,
            status TEXT DEFAULT 'pending',
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    """)
    cursor.execute("""
        INSERT INTO conversations (request_id, prompt, model, response, status)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(request_id) DO UPDATE SET
            response=excluded.response,
            status=excluded.status
    """, (request_id, prompt, model, response, status))
    conn.commit()
    conn.close()