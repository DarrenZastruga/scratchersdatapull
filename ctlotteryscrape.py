#!/usr/bin/env python3
"""Connecticut scraper v4, for the redesigned CT Lottery site.

Drop in as ctlotteryscrape.py beside the existing dual-write runner.
Only requests, beautifulsoup4, pandas and numpy are required. Import is inert.
exportScratcherRecs() returns (ratingstable, scratchertables); it never writes
Google Sheets/Supabase itself. Direct execution writes the legacy CT CSV files.

The complete listing and prize records are embedded in Next.js Flight scripts.
We decode JSON strings, never execute the site's JavaScript. Unknown/blocked
responses and incomplete crawls raise instead of replacing valid data with zeros.
Remaining total tickets are ESTIMATED proportionally from unclaimed prizes;
unclaimed does not mean unsold. Published print-run totals are used when supplied.
"""
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timezone
import json
import logging
import math
from pathlib import Path
import re
import time
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup
import numpy as np
import pandas as pd
import requests

LOGGER = logging.getLogger(__name__)
BASE_URL = 'https://www.ctlottery.org'
LIST_URL = BASE_URL + '/games/scratch-games/all'
RATING_COLUMNS = [
    'price', 'gameName', 'gameNumber', 'topprize', 'topprizeremain',
    'topprizeavail', 'extrachances', 'secondChance', 'startDate',
    'Days Since Start', 'lastdatetoclaim', 'topprizeodds', 'overallodds',
    'Current Odds of Top Prize', 'Change in Current Odds of Top Prize',
    'Current Odds of Any Prize', 'Change in Current Odds of Any Prize',
    'Odds of Profit Prize', 'Change in Odds of Profit Prize',
    'Probability of Winning Any Prize', 'Change in Probability of Any Prize',
    'Probability of Winning Profit Prize', 'Change in Probability of Profit Prize',
    'StdDev of All Prizes', 'StdDev of Profit Prizes',
    'Odds of Any Prize + 3 StdDevs', 'Odds of Profit Prize + 3 StdDevs',
    'Max Tickets to Buy', 'Expected Value of Any Prize (as % of cost)',
    'Change in Expected Value of Any Prize',
    'Expected Value of Profit Prize (as % of cost)',
    'Change in Expected Value of Profit Prize', 'Percent of Prizes Remaining',
    'Percent of Profit Prizes Remaining',
    'Ratio of Decline in Prizes to Decline in Losing Ticket',
    'Rank by Best Probability of Winning Any Prize',
    'Rank by Best Probability of Winning Profit Prize',
    'Rank by Least Expected Losses', 'Rank by Most Available Prizes',
    'Rank by Best Change in Probabilities', 'Rank Average', 'Overall Rank',
    'Rank by Cost', 'Photo', 'FAQ', 'About', 'Directory', 'Data Date',
    'Stats Page', 'gameURL',
]
TIER_COLUMNS = [
    'gameNumber', 'gameName', 'prizeamount', 'Winning Tickets At Start',
    'Winning Tickets Unclaimed', 'Prize Probability', 'Percent Tix Remaining',
    'Starting Expected Value', 'Expected Value', 'dateexported',
]


class ScrapeError(RuntimeError):
    """Actionable failure that the existing runner will report."""


def fetch_html(url):
    """Bounded retries; do not confuse an HTTP error/challenge with zero games."""
    for attempt in range(2):
        try:
            response = requests.get(url, timeout=(8, 25), headers={
                'User-Agent': 'Mozilla/5.0 (compatible; ScratcherStats data collection)',
                'Accept': 'text/html,application/xhtml+xml',
            })
            content_type = response.headers.get('Content-Type', '')
            if response.status_code != 200:
                raise ScrapeError(f'HTTP {response.status_code}; url={response.url}; type={content_type}')
            if 'html' not in content_type.lower():
                raise ScrapeError(f'Expected HTML; url={response.url}; type={content_type}')
            if re.search(r'<title>\s*(Just a moment|Access denied)', response.text, re.I):
                raise ScrapeError(f'Access challenge at {response.url}')
            return response.text
        except requests.RequestException as exc:
            if attempt:
                raise ScrapeError(f'Fetch failed for {url}: {type(exc).__name__}') from exc
            time.sleep(0.5)
    raise ScrapeError(f'Fetch failed for {url}')


def embedded_objects(html):
    """Decode streaming Flight chunks, including objects split between scripts."""
    soup = BeautifulSoup(html, 'html.parser')
    chunks = []
    for script in soup.find_all('script'):
        match = re.search(r'(?:self\.)?__next_f\.push\((\[.*\])\)\s*;?\s*$',
                          script.string or script.get_text(), re.S)
        if match:
            try:
                chunk = json.loads(match.group(1))
            except ValueError as exc:
                raise ScrapeError('Malformed embedded CT Lottery data') from exc
            if len(chunk) > 1 and chunk[0] == 1 and isinstance(chunk[1], str):
                chunks.append(chunk[1])
    text = ''.join(chunks)
    decoder = json.JSONDecoder()
    # Objects can be nested in React arrays. Decode each object start without
    # interpreting Flight references such as "$15" or running arbitrary code.
    for match in re.finditer(r'\{', text):
        try:
            value, _ = decoder.raw_decode(text, match.start())
        except ValueError:
            continue
        if isinstance(value, dict):
            yield value


def parse_listing(html):
    candidates = []
    for obj in embedded_objects(html):
        games = obj.get('games')
        if isinstance(games, list) and games and all(
                isinstance(g, dict) and 'gameNo' in g and 'ticketCostRaw' in g for g in games):
            candidates.append(games)
    if len(candidates) != 1:
        raise ScrapeError('Complete embedded scratch-game listing not found; refusing empty/first-page output')
    games = candidates[0]
    ids = [str(g['gameNo']) for g in games]
    if len(set(ids)) != len(ids) or any(not re.fullmatch(r'\d{3,5}', n) for n in ids):
        raise ScrapeError('Invalid or duplicate game identifiers in listing')
    return games


def parse_detail(html, game_number):
    candidates = [o for o in embedded_objects(html)
                  if str(o.get('gameNo')) == str(game_number) and isinstance(o.get('prizes'), list)]
    if not candidates:
        raise ScrapeError(f'#{game_number}: embedded prize detail missing or wrong game returned')
    if any(o != candidates[0] for o in candidates[1:]):
        raise ScrapeError(f'#{game_number}: conflicting embedded prize records')
    return candidates[0]


def source_date(value):
    """2099 dates mean TBD on the official site, not genuine claim deadlines."""
    if not value or str(value).lower() in ('tbd', 'unknown'):
        return ''
    try:
        parsed = date.fromisoformat(str(value)[:10])
    except ValueError as exc:
        raise ScrapeError(f'Invalid source date: {value!r}') from exc
    return '' if parsed.year >= 2099 else parsed.isoformat()


def number(value, label, integer=False):
    if isinstance(value, bool) or value is None:
        raise ScrapeError(f'Missing/invalid {label}: {value!r}')
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise ScrapeError(f'Non-numeric {label}: {value!r}') from exc
    if not math.isfinite(result) or result < 0 or (integer and not result.is_integer()):
        raise ScrapeError(f'Invalid {label}: {value!r}')
    return int(result) if integer else result


def divide(numerator, denominator):
    return numerator / denominator if denominator and denominator > 0 else None


def relative_change(current, starting):
    return divide(current - starting, abs(starting)) if current is not None and starting is not None else None


def average(values):
    valid = [v for v in values if v is not None and math.isfinite(v)]
    return sum(valid) / len(valid) if valid else None


def count_std(values):
    # Preserve the established count-based Max Tickets calculation, not a new
    # payout-distribution standard deviation. Undefined with fewer than 2 tiers.
    return float(np.std(values, ddof=1)) if len(values) > 1 else None


def build_game(game, pulled_on):
    game_number = str(game['gameNo'])
    price = number(game.get('ticketCostRaw'), 'ticket price')
    if price <= 0:
        raise ScrapeError(f'#{game_number}: ticket price must be positive')
    name_html = game.get('displayNameHtml') or game.get('gameName', '')
    name = BeautifulSoup(name_html.replace('$$', '$'), 'html.parser').get_text(' ', strip=True)
    if not name:
        raise ScrapeError(f'#{game_number}: missing game name')
    odds_match = re.fullmatch(r'\s*1\s*(?:in|:)\s*([\d,.]+)\s*', str(game.get('overallOdds', '')), re.I)
    if not odds_match:
        raise ScrapeError(f'#{game_number}: invalid overallOdds={game.get("overallOdds")!r}')
    overall = number(odds_match.group(1).replace(',', ''), 'overall odds')
    if overall <= 1:
        raise ScrapeError(f'#{game_number}: overall odds must exceed 1')
    grouped = {}
    for tier in game.get('prizes', []):
        raw_amount = tier.get('amountRaw')
        if raw_amount is None and re.fullmatch(r'(?:free\s+)?ticket', str(tier.get('amount', '')).strip(), re.I):
            raw_amount = price  # break-even credit, never a profit prize
        amount = number(raw_amount, 'prize amount')
        start = number(tier.get('total'), 'starting prize count', integer=True)
        remain = number(tier.get('remaining'), 'unclaimed prize count', integer=True)
        if remain > start or start <= 0 or amount <= 0:
            raise ScrapeError(f'#{game_number}: inconsistent prize tier {tier!r}')
        counts = grouped.setdefault(amount, [0, 0])
        counts[0] += start
        counts[1] += remain
    if not grouped:
        raise ScrapeError(f'#{game_number}: no prize tiers; refusing empty game')
    amounts = sorted(grouped, reverse=True)
    start_counts = [grouped[a][0] for a in amounts]
    remain_counts = [grouped[a][1] for a in amounts]
    winning_start, winning_remain = sum(start_counts), sum(remain_counts)
    published_total = game.get('totalTickets')
    total_start = number(published_total, 'published total tickets', integer=True) if published_total else winning_start * overall
    if total_start <= winning_start:
        raise ScrapeError(f'#{game_number}: invalid print-run total')
    # Allow rounding in published odds, but reject grossly inconsistent totals.
    if abs(total_start / winning_start - overall) / overall > 0.02:
        raise ScrapeError(f'#{game_number}: print-run total disagrees with published odds')
    total_remain = total_start * winning_remain / winning_start
    losing_start, losing_remain = total_start - winning_start, total_remain - winning_remain
    profit_amounts = [a for a in amounts if a > price]
    profit_start = sum(grouped[a][0] for a in profit_amounts)
    profit_remain = sum(grouped[a][1] for a in profit_amounts)
    top = amounts[0]
    advertised_top = number(game.get('topPrizeRaw'), 'top prize')
    if advertised_top != top:
        raise ScrapeError(f'#{game_number}: top prize disagrees with prize table ({advertised_top} vs {top})')
    top_start, top_remain = grouped[top]
    baseline_top = divide(total_start, top_start)
    current_top = divide(total_remain, top_remain)
    current_any = divide(total_remain, winning_remain)
    current_profit = divide(total_remain, profit_remain)
    baseline_profit = divide(total_start, profit_start)
    p_any = divide(winning_remain, total_remain) if total_remain else 0.0
    p_profit = divide(profit_remain, total_remain) if total_remain else 0.0
    std_any = count_std(remain_counts)
    std_profit = count_std([grouped[a][1] for a in profit_amounts])
    ev_start = sum((a - price) * grouped[a][0] for a in amounts) / total_start - price * losing_start / total_start
    ev_remain = (sum((a - price) * grouped[a][1] for a in amounts) - price * losing_remain) / total_remain if total_remain else None
    profit_ev_start = sum((a - price) * grouped[a][0] for a in profit_amounts) / total_start
    profit_ev_remain = divide(sum((a - price) * grouped[a][1] for a in profit_amounts), total_remain)
    start_date = source_date(game.get('startDate') or game.get('launchDate'))
    end_date = source_date(game.get('stopDate'))
    claim_date = source_date(game.get('endValDate'))
    images = game.get('images') or {}
    photo = urljoin(BASE_URL, images.get('full') or images.get('thumbnail') or '')
    if not images.get('full') and not images.get('thumbnail'):
        photo = ''
        LOGGER.warning('CT #%s has no source ticket photo', game_number)
    elif urlparse(photo).scheme not in ('http', 'https'):
        raise ScrapeError(f'#{game_number}: invalid photo URL')
    decline_losing = relative_change(losing_remain, losing_start)
    decline_total = relative_change(total_remain, total_start)
    row = dict.fromkeys(RATING_COLUMNS)
    row.update({
        'price': price, 'gameName': name, 'gameNumber': game_number,
        'topprize': top, 'topprizeremain': top_remain,
        'topprizeavail': 'Available' if top_remain else 'Top Prize Claimed',
        'secondChance': 'Yes' if game.get('secondChance') is True else 'No',
        'startDate': start_date, 'Days Since Start': (pulled_on - date.fromisoformat(start_date)).days if start_date else None,
        'lastdatetoclaim': claim_date, 'topprizeodds': baseline_top, 'overallodds': overall,
        'Current Odds of Top Prize': current_top,
        'Change in Current Odds of Top Prize': relative_change(current_top, baseline_top),
        'Current Odds of Any Prize': current_any,
        'Change in Current Odds of Any Prize': relative_change(current_any, total_start / winning_start),
        'Odds of Profit Prize': current_profit,
        'Change in Odds of Profit Prize': relative_change(current_profit, baseline_profit),
        'Probability of Winning Any Prize': p_any,
        'Change in Probability of Any Prize': winning_start / total_start - p_any,
        'Probability of Winning Profit Prize': p_profit,
        'Change in Probability of Profit Prize': profit_start / total_start - p_profit,
        'StdDev of All Prizes': divide(std_any, total_remain) if std_any is not None else None,
        'StdDev of Profit Prizes': divide(std_profit, total_remain) if std_profit is not None else None,
        'Odds of Any Prize + 3 StdDevs': divide(total_remain, current_any + std_any * 3) if current_any is not None and std_any is not None else None,
        'Odds of Profit Prize + 3 StdDevs': divide(total_remain, current_profit + std_profit * 3) if current_profit is not None and std_profit is not None else None,
        'Max Tickets to Buy': round(total_remain / (profit_remain - std_profit)) if std_profit is not None and profit_remain > std_profit else None,
        'Expected Value of Any Prize (as % of cost)': divide(ev_remain, price) if ev_remain is not None else None,
        'Change in Expected Value of Any Prize': divide(relative_change(ev_remain, ev_start), price) if relative_change(ev_remain, ev_start) is not None else None,
        'Expected Value of Profit Prize (as % of cost)': divide(profit_ev_remain, price) if profit_ev_remain is not None else None,
        'Change in Expected Value of Profit Prize': divide(relative_change(profit_ev_remain, profit_ev_start), price) if relative_change(profit_ev_remain, profit_ev_start) is not None else None,
        'Percent of Prizes Remaining': average([r / s for s, r in grouped.values()]),
        'Percent of Profit Prizes Remaining': average([grouped[a][1] / grouped[a][0] for a in profit_amounts]),
        'Ratio of Decline in Prizes to Decline in Losing Ticket': decline_losing / decline_total if decline_total else None,
        'Photo': photo, 'Data Date': pulled_on.isoformat(),
        'Stats Page': '/connecticut-statistics-for-each-scratcher-game',
        'gameURL': f'{BASE_URL}/games/scratch-games/{game_number}',
    })
    tiers = []
    for amount, start, remain in [(a, *grouped[a]) for a in amounts] + [(0, losing_start, losing_remain), ('Total', total_start, total_remain)]:
        tiers.append({
            'gameNumber': game_number, 'gameName': name, 'prizeamount': amount,
            'Winning Tickets At Start': start, 'Winning Tickets Unclaimed': remain,
            'Prize Probability': divide(remain, total_remain) if total_remain else 0.0,
            'Percent Tix Remaining': divide(remain, start),
            'Starting Expected Value': (amount - price) * start / total_start if amount != 'Total' else None,
            'Expected Value': divide((amount - price) * remain, total_remain) if amount != 'Total' else None,
            'dateexported': pulled_on.isoformat(),
        })
    # Extra raw fields remain in CTscratcherslist.csv, not in the ratings contract.
    raw = dict(row, endDate=end_date, source_as_of=source_date(game.get('asOf')),
               source_status=game.get('status'), total_tickets_at_start=total_start,
               estimated_total_tickets_remaining=total_remain)
    return row, tiers, raw


def add_rankings(ratings):
    def rank(column, ascending=True):
        return pd.to_numeric(ratings[column], errors='coerce').rank(ascending=ascending)
    ratings['Rank by Best Probability of Winning Any Prize'] = (rank('Current Odds of Any Prize') + rank('Probability of Winning Any Prize', False) + rank('Odds of Any Prize + 3 StdDevs')) / 3
    ratings['Rank by Best Probability of Winning Profit Prize'] = (rank('Odds of Profit Prize') + rank('Probability of Winning Profit Prize', False) + rank('Odds of Profit Prize + 3 StdDevs')) / 3
    ratings['Rank by Least Expected Losses'] = (rank('Expected Value of Any Prize (as % of cost)', False) + rank('Expected Value of Profit Prize (as % of cost)', False)) / 2
    ratings['Rank by Most Available Prizes'] = (rank('Percent of Prizes Remaining', False) + rank('Percent of Profit Prizes Remaining', False) + rank('Ratio of Decline in Prizes to Decline in Losing Ticket', False)) / 3
    ratings['Rank by Best Change in Probabilities'] = (rank('Change in Current Odds of Any Prize') + rank('Change in Current Odds of Top Prize') + rank('Change in Probability of Any Prize') + rank('Change in Probability of Profit Prize') + rank('Expected Value of Any Prize (as % of cost)', False) + rank('Expected Value of Profit Prize (as % of cost)', False)) / 6
    rank_columns = RATING_COLUMNS[RATING_COLUMNS.index('Rank by Best Probability of Winning Any Prize'):RATING_COLUMNS.index('Rank Average')]
    ratings['Rank Average'] = ratings[rank_columns].mean(axis=1)
    ratings['Overall Rank'] = ratings['Rank Average'].rank()
    ratings['Rank by Cost'] = ratings.groupby('price')['Overall Rank'].rank(method='dense')
    return ratings


def exportScratcherRecs(*, fetcher=None, output_dir='.', workers=3, pulled_on=None):
    """Existing runner entry point. Any failed eligible game rejects the crawl.

    output_dir=None disables CSV exports for tests; no database writes are made.
    """
    fetcher = fetcher or fetch_html
    pulled_on = pulled_on or datetime.now(timezone.utc).date()
    games = parse_listing(fetcher(LIST_URL))
    eligible, skipped = [], []
    for game in games:
        claim_date = source_date(game.get('endValDate'))
        if claim_date and date.fromisoformat(claim_date) < pulled_on:
            skipped.append(str(game['gameNo']))
        else:
            eligible.append(game)
    LOGGER.info('CT discovered=%d eligible=%d expired_skipped=%d', len(games), len(eligible), len(skipped))
    if not eligible:
        raise ScrapeError('CT has no eligible games; refusing empty export')
    rows, tiers, raw_rows, failures = [], [], [], []

    def scrape(game):
        game_number = str(game['gameNo'])
        detail = parse_detail(fetcher(f'{BASE_URL}/games/scratch-games/{game_number}'), game_number)
        if detail.get('ticketCostRaw') != game.get('ticketCostRaw'):
            raise ScrapeError(f'#{game_number}: listing/detail price mismatch')
        return build_game(detail, pulled_on)

    with ThreadPoolExecutor(max_workers=max(1, min(3, workers))) as pool:
        pending = {pool.submit(scrape, game): str(game['gameNo']) for game in eligible}
        for future in as_completed(pending):
            game_number = pending[future]
            try:
                row, game_tiers, raw = future.result()
                rows.append(row)
                tiers.extend(game_tiers)
                raw_rows.append(raw)
                LOGGER.info('CT #%s completed: prize_tiers=%d photo=%s', game_number, len(game_tiers) - 2, bool(row['Photo']))
            except Exception as exc:
                failures.append(game_number)
                LOGGER.error('CT #%s failed: %s', game_number, exc)
    LOGGER.info('CT summary: discovered=%d attempted=%d completed=%d skipped=%d failed=%d',
                len(games), len(eligible), len(rows), len(skipped), len(failures))
    if failures:
        raise ScrapeError(f'CT incomplete crawl: {len(failures)}/{len(eligible)} games failed ({", ".join(failures)}); no CSVs written or data returned')
    ratings = add_rankings(pd.DataFrame(rows, columns=RATING_COLUMNS).sort_values('gameNumber').reset_index(drop=True))
    ratings['topprizeavail'] = ratings['topprizeavail'].astype(str)
    tables = pd.DataFrame(tiers, columns=TIER_COLUMNS).sort_values('gameNumber', kind='stable').reset_index(drop=True)
    ratings.replace([np.inf, -np.inf], np.nan, inplace=True)
    tables.replace([np.inf, -np.inf], np.nan, inplace=True)
    if output_dir is not None:
        folder = Path(output_dir)
        folder.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(raw_rows).sort_values('gameNumber').to_csv(folder / 'CTscratcherslist.csv', index=False)
        ratings.to_csv(folder / 'CTratingstable.csv', index=False)
        tables.to_csv(folder / 'CTscratchertables.csv', index=False)
    return ratings, tables


exportCTScratcherRecs = exportScratcherRecs

if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    exportScratcherRecs()
