import asyncio
import os
import json
import logging
import aiohttp
from dotenv import load_dotenv

load_dotenv()

async def test_aggregate():
    api_key = os.getenv("DD_API_KEY")
    app_key = os.getenv("DD_APP_KEY")
    site = os.getenv("DD_SITE", "datadoghq.eu")

    headers = {
        "DD-API-KEY": api_key,
        "DD-APPLICATION-KEY": app_key,
        "Content-Type": "application/json"
    }
    
    endpoint = "https://api.datadoghq.com/api/v2/logs/analytics/aggregate"
    if "eu" in site.lower():
        endpoint = "https://api.datadoghq.eu/api/v2/logs/analytics/aggregate"
        
    payload = {
        "compute": [
            {"aggregation": "count", "type": "total"}
        ],
        "filter": {
            "query": "source:python",
            "from": "now-1h",
            "to": "now"
        }
    }
    
    async with aiohttp.ClientSession() as session:
        async with session.post(endpoint, headers=headers, json=payload) as resp:
            text = await resp.text()
            print(f"Status: {resp.status}")
            try:
                print(json.dumps(json.loads(text), indent=2))
            except:
                print(text)

if __name__ == "__main__":
    asyncio.run(test_aggregate())
