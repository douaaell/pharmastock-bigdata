import os
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "dev-only")
SQLALCHEMY_DATABASE_URI = "postgresql+psycopg2://pharma:pharma@postgres:5432/superset"
