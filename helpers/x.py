import requests
import time
from datetime import datetime, timedelta, UTC, timezone
from dotenv import load_dotenv
import os
from typing import List, Dict, Any
load_dotenv() 

# Configuration
TARGET_ACCOUNTS = [
    "unusual_whales", 
    "WatcherGuru", 
    "spectatorindex",
    "Polymarket",
    "whalewatchpoly",
    "rawsalerts",
    "DeItaone", 
    "PolymarketIntel",
    "Megatron_ron",
    "BBCBreaking",
    "Reuters",
    "AP",
    "GlobeEyeNews",
    "visegrad24",
    "TheEconomist"]  # The account you want to monitor
CHECK_INTERVAL = 5400  # Check every 2 hours (7200 seconds)
LAST_CHECKED_TIME = datetime.now(UTC) - timedelta(hours=2)  # Start by checking the last hour

def get_tweets(hours_ago: int = 2) -> List[Dict[str, Any]]:
    """
    Fetches recent tweets from a predefined list of target accounts.
    """
    blipbird_key = os.getenv("ALPHA_BLIPBIRD_API_KEY", "").strip()
    api_key = blipbird_key or os.getenv("X_API_KEY")
    if not api_key:
        print("No X search credentials configured.")
        return []
    host = "https://api.blipbird.com" if blipbird_key else "https://api.twitterapi.io"

    until_time = datetime.now(timezone.utc)
    since_time = until_time - timedelta(hours=hours_ago)
    since_str = since_time.strftime("%Y-%m-%d_%H:%M:%S_UTC")
    until_str = until_time.strftime("%Y-%m-%d_%H:%M:%S_UTC")

    all_tweets: List[Dict[str, Any]] = []
    print("-" * 50)
    for target_account in TARGET_ACCOUNTS:
        print(f"Checking for tweets from @{target_account}...")
        query = f"from:{target_account} since:{since_str} until:{until_str} include:nativeretweets"
        url = f"{host}/twitter/tweet/advanced_search"
        headers = {"X-API-Key": api_key}
        params = {"query": query, "queryType": "Latest"}
        
        seen_cursors = set()
        next_cursor = None
        while True:
            if next_cursor:
                params["cursor"] = next_cursor
            try:
                response = requests.get(
                    url, headers=headers, params=params.copy(), timeout=30, allow_redirects=False
                )
                if response.status_code in (401, 403, 410, 429):
                    print(f"Search stopped (HTTP {response.status_code}). Check the provider and quota.")
                    return all_tweets
                if response.status_code != 200:
                    print(f"Search failed for @{target_account} (HTTP {response.status_code})")
                    break
                data = response.json()
                if not isinstance(data, dict) or not isinstance(data.get("tweets"), list):
                    print(f"Invalid search response for @{target_account}")
                    break
                tweets_page = data.get("tweets", [])
                if tweets_page:
                    all_tweets.extend(tweets_page)
                if data.get("has_next_page") and data.get("next_cursor"):
                    next_cursor = data["next_cursor"]
                    if not isinstance(next_cursor, str) or next_cursor in seen_cursors:
                        break
                    seen_cursors.add(next_cursor)
                else:
                    break
            except requests.exceptions.RequestException as e:
                print(f"  Error fetching tweets for @{target_account}: {e}")
                break
    
    print("-" * 50)
    print(f"Total tweets found across all accounts: {len(all_tweets)}")
    return all_tweets



# Main monitoring loop
# def main():
#     # print(f"Starting to monitor tweets from {TARGET_ACCOUNTS}")
#     print(f"Starting to monitor tweets from accounts")
#     print(f"Checking every {CHECK_INTERVAL} seconds")
    
#     try:
#         while True:
#             tweets = get_tweets(hours_ago=2)
#             print(f"Found {len(tweets)} tweets")
#             print(f"Tweets: {tweets}")
#             time.sleep(CHECK_INTERVAL)
#     except KeyboardInterrupt:
#         print("Monitoring stopped.")

# if __name__ == "__main__":
#     main()