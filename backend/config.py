import os
from dotenv import load_dotenv

load_dotenv()

FABRIC_SQL_ENDPOINT = os.getenv("FABRIC_SQL_ENDPOINT")
FABRIC_DATABASE = os.getenv("FABRIC_DATABASE")
