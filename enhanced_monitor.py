#!/usr/bin/env python3
"""
Enhanced Shopee Restock Alert
Features added:
- Push notifications via Telegram or Discord Webhook
- Logging history to file (logs/monitor.log)
- URL validation for Shopee item pages
- Monitor multiple URLs concurrently (threading)
- Simple CLI to add/remove/list monitored URLs, and run monitor

How to use:
1. Edit config.json to set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID or DISCORD_WEBHOOK_URL
2. Run: python enhanced_monitor.py
"""

import requests
import re
import time
import logging
import json
import threading
import queue
import os
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LOG_DIR = os.path.join(BASE_DIR, "logs")
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, "monitor.log")

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding='utf-8'),
        logging.StreamHandler()
    ]
)

CONFIG_PATH = os.path.join(BASE_DIR, "config.json")
URLS_PATH = os.path.join(BASE_DIR, "watchlist.json")

DEFAULT_CONFIG = {
    "check_interval_seconds": 60,
    "telegram": {
        "enabled": False,
        "bot_token": "",
        "chat_id": ""
    },
    "discord": {
        "enabled": False,
        "webhook_url": ""
    },
    "user_agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
}

def load_config():
    if not os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH, "w", encoding="utf-8") as f:
            json.dump(DEFAULT_CONFIG, f, indent=2)
        logging.info("Created default config.json. Please edit it and enable telegram or discord for notifications.")
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)

def load_watchlist():
    if not os.path.exists(URLS_PATH):
        with open(URLS_PATH, "w", encoding="utf-8") as f:
            json.dump([], f, indent=2)
    with open(URLS_PATH, "r", encoding="utf-8") as f:
        return json.load(f)

def save_watchlist(w):
    with open(URLS_PATH, "w", encoding='utf-8') as f:
        json.dump(w, f, indent=2, ensure_ascii=False)

cfg = load_config()
watchlist = load_watchlist()

HEADERS = {"User-Agent": cfg.get("user_agent")}

def is_valid_shopee_url(url: str) -> bool:
    # Basic regex for shopee domains
    pattern = r"^https?://(www\\.)?(shopee\\.|shopee[\\w\\-]+\\.)[a-z]{2,3}(/.*)?$"
    if not re.match(pattern, url):
        return False
    try:
        r = requests.get(url, headers=HEADERS, timeout=10)
        if r.status_code != 200:
            logging.warning("Validation request returned status %s for %s", r.status_code, url)
            return False
        # Look for product-related markers
        if 'shopee' in r.text.lower() and ('product' in r.text.lower() or 'shopee product' in r.text.lower() or 'itemid' in r.text.lower() or '"name"' in r.text):
            return True
    except Exception as e:
        logging.error("Error validating URL %s : %s", url, e)
        return False
    return False

def send_telegram(message: str):
    t = cfg.get("telegram", {})
    if not t.get("enabled"): 
        return False
    token = t.get("bot_token")
    chat_id = t.get("chat_id")
    if not token or not chat_id:
        logging.error("Telegram enabled but token/chat_id missing in config.json")
        return False
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {"chat_id": chat_id, "text": message, "parse_mode": "HTML"}
    try:
        r = requests.post(url, data=payload, timeout=10)
        if r.status_code == 200:
            logging.info("Notification sent via Telegram.")
            return True
        else:
            logging.error("Telegram notify failed: %s - %s", r.status_code, r.text[:200])
    except Exception as e:
        logging.error("Telegram send error: %s", e)
    return False

def send_discord(message: str):
    d = cfg.get("discord", {})
    if not d.get("enabled"):
        return False
    webhook = d.get("webhook_url")
    if not webhook:
        logging.error("Discord enabled but webhook_url missing in config.json")
        return False
    payload = {"content": message}
    try:
        r = requests.post(webhook, json=payload, timeout=10)
        if r.status_code in (200,204):
            logging.info("Notification sent via Discord webhook.")
            return True
        else:
            logging.error("Discord notify failed: %s - %s", r.status_code, r.text[:200])
    except Exception as e:
        logging.error("Discord send error: %s", e)
    return False

def notify_all(message: str):
    sent = False
    if cfg.get("telegram", {}).get("enabled"):
        sent = send_telegram(message) or sent
    if cfg.get("discord", {}).get("enabled"):
        sent = send_discord(message) or sent
    if not sent:
        logging.warning("No notification method succeeded or enabled. Message: %s", message)

def check_stock_once(url: str) -> bool:
    """Return True if in stock, False if out of stock, None if unknown/error"""
    try:
        r = requests.get(url, headers=HEADERS, timeout=10)
        if r.status_code != 200:
            logging.warning("Status %s while fetching %s", r.status_code, url)
            return None
        text = r.text.lower()
        # Heuristics: search for stock markers. Adjust to your product page format.
        if '"stock":0' in text or '"stock": 0' in text or 'out of stock' in text or 'sold out' in text:
            return False
        # If page contains inventory numbers or variants, we treat as in stock
        if '"stock"' in text or 'add to cart' in text or 'buy now' in text:
            return True
        # fallback: unknown
        return None
    except Exception as e:
        logging.error("Error checking stock for %s : %s", url, e)
        return None

class MonitorThread(threading.Thread):
    def __init__(self, url, interval, notify_queue):
        super().__init__(daemon=True)
        self.url = url
        self.interval = interval
        self.notify_queue = notify_queue
        self.last_state = None  # None = unknown, False = out, True = in stock

    def run(self):
        logging.info("Started monitor for %s", self.url)
        while True:
            state = check_stock_once(self.url)
            logging.info("Checked %s -> %s", self.url, state)
            # if previously out or unknown, and now in stock => notify
            if state is True and self.last_state in (False, None):
                msg = f"Item back in stock: {self.url}"
                logging.info("Stock change detected: %s", msg)
                self.notify_queue.put(msg)
            self.last_state = state
            time.sleep(self.interval)

def start_all_monitors():
    threads = []
    notify_q = queue.Queue()
    interval = cfg.get("check_interval_seconds", 60)
    for url in watchlist:
        t = MonitorThread(url, interval, notify_q)
        t.start()
        threads.append(t)
    # notification dispatcher
    def dispatcher():
        while True:
            msg = notify_q.get()
            notify_all(msg)
    d = threading.Thread(target=dispatcher, daemon=True)
    d.start()
    return threads, notify_q

def cli():
    global watchlist
    print("Enhanced Shopee Restock Alert - CLI")
    print("Commands: add <url> | remove <index> | list | run | exit")
    while True:
        cmd = input(">>> ").strip()
        if not cmd:
            continue
        parts = cmd.split(maxsplit=1)
        action = parts[0].lower()
        arg = parts[1].strip() if len(parts) > 1 else None
        if action == "add" and arg:
            if not is_valid_shopee_url(arg):
                print("Invalid Shopee product URL or cannot verify. See logs for details.")
                continue
            if arg in watchlist:
                print("URL already in watchlist.")
                continue
            watchlist.append(arg)
            save_watchlist(watchlist)
            logging.info("Added to watchlist: %s", arg)
            print("Added.")
        elif action == "remove" and arg:
            try:
                idx = int(arg)
                if 0 <= idx < len(watchlist):
                    removed = watchlist.pop(idx)
                    save_watchlist(watchlist)
                    logging.info("Removed from watchlist: %s", removed)
                    print("Removed:", removed)
                else:
                    print("Index out of range.")
            except ValueError:
                print("Usage: remove <index>")
        elif action == "list":
            if not watchlist:
                print("Watchlist empty.")
            for i, u in enumerate(watchlist):
                print(i, u)
        elif action == "run":
            if not watchlist:
                print("Watchlist empty, add URLs first.")
                continue
            print("Starting monitors. Press Ctrl+C to stop.")
            logging.info("User started monitoring %d URLs", len(watchlist))
            start_all_monitors()
            try:
                while True:
                    time.sleep(1)
            except KeyboardInterrupt:
                print("Stopping...")
                logging.info("User requested stop.")
                break
        elif action == "exit":
            print("Bye.")
            break
        else:
            print("Unknown command. Commands: add <url> | remove <index> | list | run | exit")

if __name__ == '__main__':
    try:
        cli()
    except KeyboardInterrupt:
        print("\\nExiting...")
