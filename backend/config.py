import os
from dotenv import load_dotenv

load_dotenv()

FABRIC_SQL_ENDPOINT = os.getenv("FABRIC_SQL_ENDPOINT")
FABRIC_DATABASE = os.getenv("FABRIC_DATABASE")

# Fabric Data Agent (Published URL - Assistants API base)
FABRIC_DATA_AGENT_URL = os.getenv(
    "FABRIC_DATA_AGENT_URL",
    "https://api.fabric.microsoft.com/v1/workspaces/9f8d3c8b-fe51-4386-91d5-6459defa0699/dataagents/12c7bbf1-6916-4e9a-bad8-a49ce99da1df/aiassistant/openai"
)
