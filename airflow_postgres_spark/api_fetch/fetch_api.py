import psycopg2
import requests
from psycopg2.extras import execute_values

URL = "https://dummyjson.com/posts"
PG = dict(host="postgres", port=5432, dbname="postgres", user="postgres", password="123456")


def load_bronze():
    posts = requests.get(URL, params={"limit": 0}, timeout=30).json()["posts"]
    rows = [(p["id"], p["userId"], p["title"], p["body"]) for p in posts]

    conn = psycopg2.connect(**PG)
    with conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS bronze")
        cur.execute("""CREATE TABLE IF NOT EXISTS bronze.api_posts (
                           id int PRIMARY KEY, user_id int, title text, body text,
                           loaded_at timestamp DEFAULT now())""")

        cur.execute("SELECT count(*) FROM bronze.api_posts")
        before = cur.fetchone()[0]

        execute_values(cur, """INSERT INTO bronze.api_posts (id, user_id, title, body)
                               VALUES %s ON CONFLICT (id) DO NOTHING""", rows)

        cur.execute("SELECT count(*) FROM bronze.api_posts")
        after = cur.fetchone()[0]
    conn.close()

    return after - before  