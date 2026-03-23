import os
import re
import json
import time
import random
import logging
import threading
import queue
from datetime import datetime, timezone
from dataclasses import dataclass, field
from typing import List, Optional, Dict
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from dateutil import parser
from colorama import Fore, Style, init

init(autoreset=True)

BANNER = r"""
╔═══════════════════════════════════════════════════════════════════════════════╗
║   █████╗ ██████╗      ██████╗██╗  ██╗███████╗ ██████╗██╗  ██╗███████╗██████╗  ║ 
║  ██╔══██╗██╔══██╗    ██╔════╝██║  ██║██╔════╝██╔════╝██║ ██╔╝██╔════╝██╔══██╗ ║    
║  ███████║██████╔╝    ██║     ███████║█████╗  ██║     █████╔╝ █████╗  ██████╔╝ ║ 
║  ██╔══██║██╔══██╗    ██║     ██╔══██║██╔══╝  ██║     ██╔═██╗ ██╔══╝  ██╔══██╗ ║  
║  ██║  ██║██║  ██║    ╚██████╗██║  ██║███████╗╚██████╗██║  ██╗███████╗██║  ██║ ║  
║  ╚═╝  ╚═╝╚═╝  ╚═╝     ╚═════╝╚═╝  ╚═╝╚══════╝ ╚═════╝╚═╝  ╚═╝╚══════╝╚═╝  ╚═╝ ║ 
║                               dc user arian69000                                                    ║                                             
║                          PROMO CHECKER BY ARIAN69000                          ║ 
╚═══════════════════════════════════════════════════════════════════════════════╝
"""

CONFIG = {
    "promos_file": "promos.txt",
    "proxies_file": "output_proxies/working_proxies.txt",
    "output_dir": "output",
    "num_threads": 3,
    "request_timeout": 30,
    "max_retries": 3,
    "proxy_failure_threshold": 2,
    "rate_limit_delay": 30,
    "retry_backoff_factor": 2,
    "write_queue_batch_size": 5,
    "write_queue_flush_interval": 8.0,
    "proxy_cooldown_seconds": 300,
    "score_success_weight": 1.0,
    "score_failure_penalty": 1.0,
    "score_response_penalty_factor": 0.3,
    "score_base": 100,
    "proxyless_rate": 0.4,
    "proxyless_burst": 2,
    "default_retry_after": 60,
}

_USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36 Edg/123.0.0.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
]

_STATIC_HEADERS = {
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "same-origin",
}

os.makedirs(CONFIG["output_dir"], exist_ok=True)

logging.basicConfig(
    filename=os.path.join(CONFIG["output_dir"], "checker.log"),
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

thread_local = threading.local()

def get_session() -> requests.Session:
    if not hasattr(thread_local, "session"):
        session = requests.Session()
        session.headers.update(_STATIC_HEADERS)
        session.headers["User-Agent"] = random.choice(_USER_AGENTS)
        thread_local.session = session
    return thread_local.session

def rotate_user_agent():
    session = get_session()
    session.headers["User-Agent"] = random.choice(_USER_AGENTS)

class AdaptiveRateLimiter:

    def __init__(self, rate: float, capacity: float):
        self._rate = rate
        self._min_rate = rate / 4
        self._max_rate = rate
        self._capacity = capacity
        self._tokens = capacity
        self._last_refill = time.monotonic()
        self._pause_until = 0.0
        self._lock = threading.Lock()
        self._429_count = 0
        self._consecutive_success = 0

    def _refill(self):
        now = time.monotonic()
        elapsed = now - self._last_refill
        self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
        self._last_refill = now

    def acquire(self):
        while True:
            with self._lock:
                now = time.monotonic()
                remaining_pause = self._pause_until - now
                if remaining_pause > 0:
                    wait = min(remaining_pause, 1.0)
                else:
                    self._refill()
                    if self._tokens >= 1.0:
                        self._tokens -= 1.0
                        return
                    wait = max(0.05, (1.0 - self._tokens) / max(self._rate, 0.001))
                    wait = min(wait, 1.0)
            time.sleep(wait)

    def on_429(self, retry_after: float):

        with self._lock:
            self._429_count += 1
            self._consecutive_success = 0

            pause_end = time.monotonic() + retry_after
            if pause_end > self._pause_until:
                self._pause_until = pause_end

            self._tokens = 0.0

            self._rate = max(self._min_rate, self._rate * 0.5)
            logging.warning(
                f"429 received. Global pause for {retry_after:.0f}s. "
                f"New rate: {self._rate:.3f} req/s"
            )

    def on_success(self):

        with self._lock:
            self._consecutive_success += 1
            if self._consecutive_success % 20 == 0 and self._rate < self._max_rate:
                self._rate = min(self._max_rate, self._rate * 1.1)

    @property
    def rate_limit_count(self) -> int:
        return self._429_count

    @property
    def current_rate(self) -> float:
        return self._rate

def validate_proxy_format(proxy: str) -> Optional[Dict]:
    proxy = proxy.strip()
    at_match = re.match(r'^([^:]+):([^@]+)@(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}):(\d+)$', proxy)
    if at_match:
        user, password, ip, port = at_match.groups()
        return {'ip': ip, 'port': port, 'user': user, 'password': password,
                'auth_required': True, 'original': proxy}
    colon_match = re.match(r'^(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}):(\d+):([^:]+):([^:]+)$', proxy)
    if colon_match:
        ip, port, user, password = colon_match.groups()
        return {'ip': ip, 'port': port, 'user': user, 'password': password,
                'auth_required': True, 'original': proxy}
    simple_match = re.match(r'^(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}):(\d+)$', proxy)
    if simple_match:
        ip, port = simple_match.groups()
        return {'ip': ip, 'port': port, 'user': None, 'password': None,
                'auth_required': False, 'original': proxy}
    return None

@dataclass
class ProxyStats:
    proxy_str: str
    success_count: int = 0
    failure_count: int = 0
    avg_response_time: float = 0.0
    last_used: float = 0.0
    cooldown_until: float = 0.0
    is_alive: bool = True

    def update_success(self, elapsed: float):
        self.success_count += 1
        total = self.success_count + self.failure_count
        self.avg_response_time = (self.avg_response_time * (total - 1) + elapsed) / total
        self.last_used = time.time()
        self.cooldown_until = 0

    def mark_failure(self, cooldown: float):
        self.failure_count += 1
        self.cooldown_until = time.time() + cooldown
        if self.failure_count >= CONFIG["proxy_failure_threshold"]:
            self.is_alive = False

    def score(self) -> float:
        if not self.is_alive or self.cooldown_until > time.time():
            return -float('inf')
        base = CONFIG["score_base"]
        score = base
        score += self.success_count * CONFIG["score_success_weight"]
        score -= self.failure_count * CONFIG["score_failure_penalty"]
        score -= self.avg_response_time * CONFIG["score_response_penalty_factor"]
        return score


class ProxyManager:
    def __init__(self, proxy_list: List[str]):
        self.proxies: Dict[str, ProxyStats] = {}
        self.lock = threading.RLock()
        for p in proxy_list:
            if validate_proxy_format(p):
                self.proxies[p] = ProxyStats(p)
            else:
                logging.warning(f"Invalid proxy format skipped: {p}")

    def get_best_proxy(self) -> Optional[str]:
        with self.lock:
            now = time.time()
            available = [p for p in self.proxies.values() if p.is_alive and p.cooldown_until <= now]
            if not available:
                return None
            scored = [(p.proxy_str, p.score()) for p in available]
            scored.sort(key=lambda x: x[1], reverse=True)
            candidates = [proxy for proxy, _ in scored[:5]]
            return random.choice(candidates) if candidates else None

    def mark_success(self, proxy_str: str, response_time: float):
        with self.lock:
            stats = self.proxies.get(proxy_str)
            if stats:
                stats.update_success(response_time)

    def mark_failure(self, proxy_str: str):
        with self.lock:
            stats = self.proxies.get(proxy_str)
            if stats:
                stats.mark_failure(CONFIG["proxy_cooldown_seconds"])

    def get_alive_count(self) -> int:
        with self.lock:
            now = time.time()
            return sum(1 for p in self.proxies.values() if p.is_alive and p.cooldown_until <= now)

class ResultWriter:
    def __init__(self, output_dir: str):
        self.output_dir = output_dir
        os.makedirs(output_dir, exist_ok=True)
        self.file_queues = {
            'unclaimed': queue.Queue(),
            'claimed': queue.Queue(),
            'invalid': queue.Queue(),
            'error': queue.Queue()
        }
        self.stop_event = threading.Event()
        self.writer_thread = threading.Thread(target=self._writer_loop, daemon=True)
        self.writer_thread.start()

    def _writer_loop(self):
        batch_size = CONFIG["write_queue_batch_size"]
        flush_interval = CONFIG["write_queue_flush_interval"]
        while not self.stop_event.is_set() or any(not q.empty() for q in self.file_queues.values()):
            for category, q in self.file_queues.items():
                lines = []
                try:
                    while len(lines) < batch_size:
                        lines.append(q.get_nowait())
                except queue.Empty:
                    pass
                if lines:
                    filepath = os.path.join(self.output_dir, f"{category}_promos.txt")
                    with open(filepath, 'a', encoding='utf-8') as f:
                        f.write('\n'.join(lines) + '\n')
            time.sleep(flush_interval)

    def add_result(self, category: str, promo_url: str):
        if category in self.file_queues:
            self.file_queues[category].put(promo_url)

    def stop(self):
        self.stop_event.set()
        self.writer_thread.join(timeout=5)

class Stats:
    def __init__(self):
        self.lock = threading.Lock()
        self.total = 0
        self.unclaimed = 0
        self.claimed = 0
        self.invalid = 0
        self.errors = 0
        self.rate_limited = 0
        self.start_time = time.time()

    def increment(self, category: str):
        with self.lock:
            if category == 'unclaimed':
                self.unclaimed += 1
            elif category == 'claimed':
                self.claimed += 1
            elif category == 'invalid':
                self.invalid += 1
            elif category == 'rate_limited':
                self.rate_limited += 1
                return
            else:
                self.errors += 1
            self.total += 1

    def get_summary(self):
        with self.lock:
            return {
                'total': self.total,
                'unclaimed': self.unclaimed,
                'claimed': self.claimed,
                'invalid': self.invalid,
                'errors': self.errors,
                'rate_limited': self.rate_limited,
                'elapsed': time.time() - self.start_time
            }

def check_promo(
    promo_code: str,
    proxy_mgr: Optional[ProxyManager],
    stats: Stats,
    writer: ResultWriter,
    rate_limiter: Optional[AdaptiveRateLimiter] = None,
):
    timeout = CONFIG["request_timeout"]
    max_retries = CONFIG["max_retries"]
    backoff = CONFIG["retry_backoff_factor"]
    default_retry_after = CONFIG["default_retry_after"]

    session = get_session()

    for attempt in range(max_retries + 1):
        if rate_limiter:
            rotate_user_agent()
            rate_limiter.acquire()

        proxy_str = proxy_mgr.get_best_proxy() if proxy_mgr else None
        proxies = None
        if proxy_str:
            info = validate_proxy_format(proxy_str)
            if info:
                if info['auth_required']:
                    proxy_url = f"http://{info['user']}:{info['password']}@{info['ip']}:{info['port']}"
                else:
                    proxy_url = f"http://{info['ip']}:{info['port']}"
                proxies = {"http": proxy_url, "https": proxy_url}

        start = time.time()
        url = (
            f"https://discord.com/api/v9/entitlements/gift-codes/{promo_code}"
            "?with_application=false&with_subscription_plan=true"
        )

        try:
            resp = session.get(url, proxies=proxies, timeout=timeout)
            elapsed = time.time() - start

            if resp.status_code == 200:
                try:
                    data = resp.json()
                except json.JSONDecodeError:
                    if proxy_mgr and proxy_str:
                        proxy_mgr.mark_failure(proxy_str)
                    stats.increment('error')
                    writer.add_result('error', f"https://promos.discord.gg/{promo_code}")
                    print(f"{Fore.MAGENTA}JSON decode error {promo_code} | Time: {elapsed:.2f}s{Style.RESET_ALL}")
                    break

                if proxy_mgr and proxy_str:
                    proxy_mgr.mark_success(proxy_str, elapsed)
                if rate_limiter:
                    rate_limiter.on_success()

                uses = data.get('uses', 0)
                max_uses = data.get('max_uses', 1)
                redeemed = data.get('redeemed', False)
                expires_at = data.get('expires_at')

                days_left = None
                if expires_at:
                    try:
                        expiry = parser.isoparse(expires_at)
                        days_left = (expiry - datetime.now(timezone.utc)).days
                    except Exception:
                        pass

                promo_url = f"https://promos.discord.gg/{promo_code}"

                if uses == 0 and not redeemed:
                    stats.increment('unclaimed')
                    writer.add_result('unclaimed', promo_url)
                    print(f"{Fore.GREEN}Unclaimed {promo_code} | Days: {days_left if days_left is not None else '?'} | Time: {elapsed:.2f}s{Style.RESET_ALL}")
                elif uses >= 1 and max_uses == 1:
                    stats.increment('claimed')
                    writer.add_result('claimed', promo_url)
                    print(f"{Fore.RED}Claimed   {promo_code} | Time: {elapsed:.2f}s{Style.RESET_ALL}")
                else:
                    stats.increment('error')
                    writer.add_result('error', promo_url)
                    print(f"{Fore.YELLOW}Unclear   {promo_code} | Uses: {uses}/{max_uses} | Time: {elapsed:.2f}s{Style.RESET_ALL}")
                break

            elif resp.status_code == 404:
                if proxy_mgr and proxy_str:
                    proxy_mgr.mark_success(proxy_str, elapsed)
                if rate_limiter:
                    rate_limiter.on_success()
                stats.increment('invalid')
                writer.add_result('invalid', f"https://promos.discord.gg/{promo_code}")
                print(f"{Fore.YELLOW}Invalid   {promo_code} | Time: {elapsed:.2f}s{Style.RESET_ALL}")
                break

            elif resp.status_code == 429:
                stats.increment('rate_limited')

                retry_after_raw = resp.headers.get("Retry-After")
                if retry_after_raw:
                    try:
                        retry_after = float(retry_after_raw)
                    except ValueError:
                        try:
                            retry_after = max(
                                0,
                                (parser.parse(retry_after_raw) - datetime.now(timezone.utc)).total_seconds()
                            )
                        except Exception:
                            retry_after = float(default_retry_after)
                else:
                    retry_after = float(default_retry_after)

                retry_after = max(retry_after, 5.0)

                print(
                    f"{Fore.YELLOW}Rate limited on {promo_code} | "
                    f"Waiting {retry_after:.0f}s (attempt {attempt + 1}/{max_retries + 1})"
                    f"{Style.RESET_ALL}"
                )
                logging.warning(f"429 on {promo_code}, Retry-After={retry_after:.0f}s, attempt {attempt+1}")

                if proxy_mgr and proxy_str:
                    proxy_mgr.mark_failure(proxy_str)
                elif rate_limiter:
                    rate_limiter.on_429(retry_after)
                else:
                    time.sleep(retry_after)

                if attempt >= max_retries:
                    stats.increment('error')
                    writer.add_result('error', f"https://promos.discord.gg/{promo_code}")
                    print(f"{Fore.MAGENTA}Max retries hit on {promo_code} after 429s{Style.RESET_ALL}")
                    break

            else:
                if proxy_mgr and proxy_str:
                    proxy_mgr.mark_failure(proxy_str)
                if attempt < max_retries:
                    wait = (backoff ** attempt) * 2 + random.uniform(0.5, 2.0)
                    logging.warning(f"HTTP {resp.status_code} on {promo_code}, retry {attempt+1} in {wait:.1f}s")
                    time.sleep(wait)
                    continue
                else:
                    stats.increment('error')
                    writer.add_result('error', f"https://promos.discord.gg/{promo_code}")
                    print(f"{Fore.MAGENTA}HTTP {resp.status_code} {promo_code} | Time: {elapsed:.2f}s{Style.RESET_ALL}")
                    break

        except requests.exceptions.RequestException as e:
            if proxy_mgr and proxy_str:
                proxy_mgr.mark_failure(proxy_str)
            if attempt < max_retries:
                wait = (backoff ** attempt) * 2 + random.uniform(0.5, 2.0)
                logging.debug(f"Network error on {promo_code}: {e}. Retry {attempt+1} in {wait:.1f}s")
                time.sleep(wait)
                continue
            else:
                stats.increment('error')
                writer.add_result('error', f"https://promos.discord.gg/{promo_code}")
                logging.error(f"Max retries exceeded for {promo_code} due to network error: {e}")
                print(f"{Fore.MAGENTA}Network error {promo_code} after {max_retries} retries{Style.RESET_ALL}")
                break

def main():
    print(Style.BRIGHT + Fore.CYAN + BANNER + Style.RESET_ALL)

    try:
        with open(CONFIG["promos_file"], "r") as f:
            promos_raw = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        print(Fore.RED + f"Promo file '{CONFIG['promos_file']}' not found.")
        return

    if not promos_raw:
        print(Fore.RED + "Promo file is empty.")
        return

    promos = list(set(promos_raw))
    if len(promos) < len(promos_raw):
        print(Fore.YELLOW + f"Removed {len(promos_raw)-len(promos)} duplicate promo entries.")
        with open(CONFIG["promos_file"], 'w') as f:
            f.write('\n'.join(promos) + '\n')

    promo_codes = [entry.split('/')[-1] for entry in promos]

    print(Fore.CYAN + f"\nPromos to check: {len(promo_codes)}")

    use_proxies = input(Fore.CYAN + "\nUse proxies during checking? (y/n): " + Style.RESET_ALL).strip().lower()

    proxy_list = []
    proxy_mgr = None
    rate_limiter = None

    if use_proxies == 'y':
        if os.path.exists(CONFIG["proxies_file"]):
            with open(CONFIG["proxies_file"], "r") as f:
                proxy_list = [line.strip() for line in f if line.strip()]
            if proxy_list:
                print(Fore.GREEN + f"\nLoaded {len(proxy_list)} proxies from {CONFIG['proxies_file']}")
                proxy_mgr = ProxyManager(proxy_list)
            else:
                print(Fore.YELLOW + f"\n{CONFIG['proxies_file']} is empty. Falling back to proxyless mode.")
        else:
            print(Fore.YELLOW + f"\n{CONFIG['proxies_file']} not found. Falling back to proxyless mode.")
    else:
        print(Fore.CYAN + "\nRunning in proxyless mode...")

    alive_proxies = proxy_mgr.get_alive_count() if proxy_mgr else 0

    if alive_proxies:
        print(Fore.CYAN + f"Active proxies: {alive_proxies}")
        num_threads = CONFIG["num_threads"]
    else:
        print(Fore.YELLOW + "No active proxies — activating proxyless rate limiter.")
        num_threads = 1
        rate_limiter = AdaptiveRateLimiter(
            rate=CONFIG["proxyless_rate"],
            capacity=CONFIG["proxyless_burst"],
        )
        est_minutes = len(promo_codes) / (CONFIG["proxyless_rate"] * 60)
        print(
            Fore.CYAN +
            f"Rate limiter active: ~{CONFIG['proxyless_rate']} req/s "
            f"(est. {est_minutes:.1f} min for {len(promo_codes)} promos)"
        )

    confirm = input(Fore.CYAN + "\nStart checking? (y/n): ").strip().lower()
    if confirm != 'y':
        print(Fore.RED + "Aborted.")
        return

    writer = ResultWriter(CONFIG["output_dir"])
    stats = Stats()

    print(Fore.CYAN + "\nChecking...\n")
    time.sleep(1)

    with ThreadPoolExecutor(max_workers=num_threads) as executor:
        futures = []
        for i, code in enumerate(promo_codes):
            if i > 0 and num_threads > 1:
                time.sleep(random.uniform(0.1, 0.5))
            futures.append(
                executor.submit(check_promo, code, proxy_mgr, stats, writer, rate_limiter)
            )
        for _ in as_completed(futures):
            pass

    writer.stop()

    summary = stats.get_summary()
    print("\n" + Style.BRIGHT + Fore.CYAN + "=" * 60)
    print("FINAL SUMMARY")
    print("=" * 60)
    print(f"{Fore.GREEN}Unclaimed promos: {summary['unclaimed']}")
    print(f"{Fore.RED}Claimed promos:   {summary['claimed']}")
    print(f"{Fore.YELLOW}Invalid promos:   {summary['invalid']}")
    print(f"{Fore.MAGENTA}Errors:           {summary['errors']}")
    print(f"{Fore.YELLOW}Rate limited:{summary['rate_limited']}")
    print(f"{Fore.WHITE}Total processed:  {summary['total']}")
    print(f"{Fore.WHITE}Time elapsed:     {summary['elapsed']:.1f}s")
    if rate_limiter:
        print(f"{Fore.CYAN}Rate limiter 429s:{rate_limiter.rate_limit_count} | "
              f"Final rate: {rate_limiter.current_rate:.3f} req/s")
    print(Style.RESET_ALL)

    logging.info(
        f"SUMMARY - Unclaimed: {summary['unclaimed']}, Claimed: {summary['claimed']}, "
        f"Invalid: {summary['invalid']}, Errors: {summary['errors']}, "
        f"RateLimited: {summary['rate_limited']}"
    )

    input("\n" + Fore.CYAN + "Press Enter to exit..." + Style.RESET_ALL)


if __name__ == "__main__":
    main()