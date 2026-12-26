import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

SQLALCHEMY_DATABASE_URI = (
    "postgresql+psycopg2://"
    f"{os.environ['SUPERSET_DB_USER']}:"
    f"{os.environ['SUPERSET_DB_PASSWORD']}"
    "@postgres:5432/superset_db"
)

WTF_CSRF_ENABLED = True

ENABLE_PROXY_FIX = False

FEATURE_FLAGS = {
    "ALERT_REPORTS": False,
}
