import argparse
import asyncio
import json
import logging
import math
import re
import signal
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

import aiohttp
from aiohttp import client_exceptions

try:
    import redis.asyncio as redis
except ImportError as exc:  # pragma: no cover - runtime dependency guard
    raise RuntimeError("Missing dependency: redis>=5.0. Install requirements first.") from exc

try:
    import yaml
except ImportError:
    yaml = None


LOGGER = logging.getLogger("sporttery-odds-monitor")

DEFAULT_FETCH_INTERVAL = 25
DEFAULT_REQUEST_TIMEOUT = 10
DEFAULT_RETRY_TIMES = 3
DEFAULT_RETRY_WAIT = 3
DEFAULT_BONUS_CHANGE_THRESHOLD = 0.01
DEFAULT_REDIS_KEY_PREFIX = "zgzcw:bjzs:match:"
DEFAULT_REDIS_HOST = "localhost"
DEFAULT_REDIS_PORT = 6379
DEFAULT_REDIS_DB = 0
DEFAULT_REDIS_PASSWORD = ""
DEFAULT_REQUEST_COOKIE = ""
DEFAULT_PREDICT_ON_CHANGE_ONLY = True
DEFAULT_HISTORY_MAX_POINTS = 800
DEFAULT_OPENING_LOOKBACK_DAYS = 30
DEFAULT_REQUEST_MIN_INTERVAL_SECONDS = 3.0
DEFAULT_RATE_LIMIT_COOLDOWN_SECONDS = 300
DEFAULT_PREDICTION_WEIGHTS = {
    "home_advantage": 0.08,
    "draw_bias": 0.03,
    "handicap_factor": 0.10,
    "euro_trend_factor": 0.25,
    "asian_trend_factor": 0.20,
}
DEFAULT_FUSION_WEIGHTS = {
    "poisson": 0.45,
    "odds": 0.55,
}

# Single source mode: only use zgzcw bjzs page.
DEFAULT_API_URL_TEMPLATE = "https://plzx.zgzcw.com/bjzs"
DEFAULT_API_URL_TEMPLATES = [DEFAULT_API_URL_TEMPLATE]
DEFAULT_MATCH_LIST_API_URL_TEMPLATE = DEFAULT_API_URL_TEMPLATE
DEFAULT_MATCH_LIST_API_URL_TEMPLATES = [DEFAULT_MATCH_LIST_API_URL_TEMPLATE]

STATUS_MAP = {
    0: "未开售",
    1: "销售中",
    2: "已截止",
    3: "已结束",
    4: "腰斩/延期",
}

ODDS_FIELDS = (
    "win_odds",
    "draw_odds",
    "lose_odds",
    "handicap_win_odds",
    "handicap_draw_odds",
    "handicap_lose_odds",
)
OUTCOME_LABELS = {
    "win": "主胜",
    "draw": "平局",
    "lose": "客胜",
}
ASIAN_OUTCOME_LABELS = {
    "win": "让胜",
    "draw": "让平",
    "lose": "让负",
}
INVALID_TEAM_TOKENS = {
    "tr",
    "td",
    "th",
    "tbody",
    "thead",
    "table",
    "tab",
    "body",
    "html",
    "head",
    "div",
    "span",
    "script",
    "style",
    "hr",
}


@dataclass
class MatchOdds:
    match_id: str
    home_team: str
    away_team: str
    kickoff_time: str
    match_status: int
    win_odds: float
    draw_odds: float
    lose_odds: float
    handicap: float
    handicap_win_odds: float
    handicap_draw_odds: float
    handicap_lose_odds: float
    fetched_at: str


class SportteryOddsMonitor:
    def __init__(
        self,
        redis_host: str = DEFAULT_REDIS_HOST,
        redis_port: int = DEFAULT_REDIS_PORT,
        redis_db: int = DEFAULT_REDIS_DB,
        redis_password: str = DEFAULT_REDIS_PASSWORD,
        fetch_interval: int = DEFAULT_FETCH_INTERVAL,
        request_timeout: int = DEFAULT_REQUEST_TIMEOUT,
        retry_times: int = DEFAULT_RETRY_TIMES,
        retry_wait: int = DEFAULT_RETRY_WAIT,
        bonus_change_threshold: float = DEFAULT_BONUS_CHANGE_THRESHOLD,
        redis_key_prefix: str = DEFAULT_REDIS_KEY_PREFIX,
        webhook_url: str = "",
        monitored_matches: Optional[list[dict[str, str]]] = None,
        api_url_template: str = DEFAULT_API_URL_TEMPLATE,
        api_url_templates: Optional[list[str]] = None,
        match_list_api_url_template: str = DEFAULT_MATCH_LIST_API_URL_TEMPLATE,
        match_list_api_url_templates: Optional[list[str]] = None,
        request_cookie: str = DEFAULT_REQUEST_COOKIE,
        predict_on_change_only: bool = DEFAULT_PREDICT_ON_CHANGE_ONLY,
        history_max_points: int = DEFAULT_HISTORY_MAX_POINTS,
        opening_lookback_days: int = DEFAULT_OPENING_LOOKBACK_DAYS,
        request_min_interval_seconds: float = DEFAULT_REQUEST_MIN_INTERVAL_SECONDS,
        rate_limit_cooldown_seconds: int = DEFAULT_RATE_LIMIT_COOLDOWN_SECONDS,
        prediction_weights: Optional[dict[str, float]] = None,
        fusion_weights: Optional[dict[str, float]] = None,
    ) -> None:
        if api_url_templates:
            templates = [str(item).strip() for item in api_url_templates if str(item).strip()]
        else:
            templates = DEFAULT_API_URL_TEMPLATES.copy()
            if api_url_template and api_url_template not in templates:
                templates.insert(0, api_url_template)

        if match_list_api_url_templates:
            match_list_templates = [
                str(item).strip() for item in match_list_api_url_templates if str(item).strip()
            ]
        else:
            match_list_templates = DEFAULT_MATCH_LIST_API_URL_TEMPLATES.copy()
            if (
                match_list_api_url_template
                and match_list_api_url_template not in match_list_templates
            ):
                match_list_templates.insert(0, match_list_api_url_template)

        weights = DEFAULT_PREDICTION_WEIGHTS.copy()
        if prediction_weights:
            for key, value in prediction_weights.items():
                if key in weights:
                    try:
                        weights[key] = float(value)
                    except (TypeError, ValueError):
                        pass

        fuse = DEFAULT_FUSION_WEIGHTS.copy()
        if fusion_weights:
            for key, value in fusion_weights.items():
                if key in fuse:
                    try:
                        fuse[key] = float(value)
                    except (TypeError, ValueError):
                        pass

        self.config = {
            "redis_host": redis_host,
            "redis_port": redis_port,
            "redis_db": redis_db,
            "redis_password": redis_password,
            "fetch_interval": fetch_interval,
            "request_timeout": request_timeout,
            "retry_times": retry_times,
            "retry_wait": retry_wait,
            "bonus_change_threshold": bonus_change_threshold,
            "redis_key_prefix": redis_key_prefix,
            "webhook_url": webhook_url,
            "api_url_template": api_url_template,
            "api_url_templates": templates,
            "match_list_api_url_template": match_list_api_url_template,
            "match_list_api_url_templates": match_list_templates,
            "request_cookie": request_cookie,
            "predict_on_change_only": bool(predict_on_change_only),
            "history_max_points": max(100, int(history_max_points)),
            "opening_lookback_days": max(3, int(opening_lookback_days)),
            "request_min_interval_seconds": max(0.2, float(request_min_interval_seconds)),
            "rate_limit_cooldown_seconds": max(30, int(rate_limit_cooldown_seconds)),
            "prediction_weights": weights,
            "fusion_weights": fuse,
        }
        self.monitored_matches = monitored_matches or []
        self.session: Optional[aiohttp.ClientSession] = None
        self.redis_client: Optional[redis.Redis] = None
        self._stopping = asyncio.Event()
        self._local_cache: dict[str, MatchOdds] = {}
        self._history_cache: dict[str, list[MatchOdds]] = {}
        self._opening_seeded_matches: set[str] = set()
        self._initial_logged_matches: set[str] = set()
        self._opening_backfill_blocked = False
        self._last_http_request_monotonic = 0.0
        self._rate_limited_until_monotonic = 0.0

    async def init(self) -> None:
        timeout = aiohttp.ClientTimeout(total=self.config["request_timeout"])
        connector = aiohttp.TCPConnector(limit=50)
        self.session = aiohttp.ClientSession(timeout=timeout, connector=connector)
        self.redis_client = redis.Redis(
            host=self.config["redis_host"],
            port=self.config["redis_port"],
            db=self.config["redis_db"],
            password=self.config["redis_password"] or None,
            decode_responses=True,
        )

        try:
            await self.redis_client.ping()
            LOGGER.info("Redis连接成功")
        except Exception:
            LOGGER.warning("Redis不可用，已切换为内存缓存", exc_info=True)
            await self.redis_client.aclose()
            self.redis_client = None

    async def close(self) -> None:
        if self.session and not self.session.closed:
            await self.session.close()
        if self.redis_client:
            await self.redis_client.aclose()

    async def fetch_match_odds(
        self, match_id: str, preloaded_page: Optional[str] = None
    ) -> Optional[dict[str, Any]]:
        if preloaded_page:
            parsed = _parse_bjzs_match_page(preloaded_page, match_id)
            if parsed:
                return parsed

        if not self.session:
            raise RuntimeError("HTTP session not initialized")

        url_templates: list[str] = self.config.get("api_url_templates", [self.config["api_url_template"]])
        urls = [_build_url_template(template, match_id=match_id) for template in url_templates]
        headers = _build_bjzs_headers(self.config.get("request_cookie", ""))

        for url in urls:
            for attempt in range(1, self.config["retry_times"] + 1):
                try:
                    LOGGER.debug("开始请求赔率页面: %s", url)
                    await self._before_http_request()
                    async with self.session.get(url, headers=headers) as response:
                        if response.status != 200:
                            raise ValueError(f"Unexpected status code: {response.status}")
                        text = await response.text()
                        if not text:
                            raise ValueError("Empty response body")
                        if _is_rate_limited_page(text):
                            self._mark_rate_limited()
                            raise RuntimeError("触发站点频率限制，已进入冷却期")
                        if _is_access_verification_page(text):
                            raise RuntimeError("被站点验证页拦截，请在config.request_cookie填写浏览器Cookie")
                        if "</html" in text.lower():
                            parsed = _parse_bjzs_match_page(text, match_id)
                            if parsed:
                                return parsed
                            raise ValueError(f"页面中未找到该比赛ID: {match_id}")
                        payload = _parse_payload(text)

                        code = payload.get("code")
                        if code not in (None, 0, "0"):
                            raise ValueError(f"接口业务码异常: {code}")
                        return payload
                except client_exceptions.ClientConnectorDNSError as exc:
                    LOGGER.warning(
                        "DNS解析失败 url=%s 比赛=%s 重试=%s/%s 错误=%s",
                        url,
                        match_id,
                        attempt,
                        self.config["retry_times"],
                        exc,
                    )
                    if attempt < self.config["retry_times"]:
                        await asyncio.sleep(self.config["retry_wait"])
                    else:
                        LOGGER.warning("当前地址重试结束，比赛%s准备继续下一地址", match_id)
                except Exception as exc:
                    if attempt < self.config["retry_times"]:
                        LOGGER.warning(
                            "抓取失败 比赛=%s 地址=%s 重试=%s/%s 错误=%s",
                            match_id,
                            url,
                            attempt,
                            self.config["retry_times"],
                            exc,
                        )
                        await asyncio.sleep(self.config["retry_wait"])
                    else:
                        LOGGER.warning("该地址重试已耗尽 比赛=%s 地址=%s", match_id, url)

        LOGGER.error("全部地址抓取失败 比赛=%s", match_id, exc_info=True)
        return None

    async def fetch_market_page_once(self) -> Optional[str]:
        if not self.session:
            raise RuntimeError("HTTP session not initialized")

        headers = _build_bjzs_headers(self.config.get("request_cookie", ""))
        url_templates: list[str] = self.config.get(
            "match_list_api_url_templates",
            [self.config["match_list_api_url_template"]],
        )

        for url_template in url_templates:
            base_url = _build_url_template(url_template, page_no=1, page_size=30, date="")
            if not base_url:
                continue
            for url in _candidate_bjzs_urls(base_url):
                for attempt in range(1, self.config["retry_times"] + 1):
                    try:
                        await self._before_http_request()
                        async with self.session.get(url, headers=headers) as response:
                            if response.status != 200:
                                if attempt == self.config["retry_times"]:
                                    LOGGER.warning("列表页请求失败 状态=%s 地址=%s", response.status, url)
                                await asyncio.sleep(self.config["retry_wait"])
                                continue
                            body = await response.text()
                            if _is_rate_limited_page(body):
                                self._mark_rate_limited()
                                LOGGER.warning("触发站点频率限制，进入冷却期后再试")
                                return None
                            if _is_access_verification_page(body):
                                LOGGER.error(
                                    "被验证页拦截 地址=%s；请在config.request_cookie填写已验证Cookie",
                                    url,
                                )
                                return None
                            if "</html" in body.lower():
                                return body
                    except Exception:
                        if attempt == self.config["retry_times"]:
                            LOGGER.warning("列表页请求异常 地址=%s", url, exc_info=True)
                        await asyncio.sleep(self.config["retry_wait"])
        return None

    async def fetch_available_matches(self, limit: int = 30, page_size: int = 30) -> list[dict[str, str]]:
        if not self.session:
            raise RuntimeError("HTTP session not initialized")

        matches: list[dict[str, str]] = []
        seen_match_ids: set[str] = set()
        headers = _build_bjzs_headers(self.config.get("request_cookie", ""))
        url_templates = self.config.get(
            "match_list_api_url_templates",
            [self.config["match_list_api_url_template"]],
        )
        for url_template in url_templates:
            base_url = _build_url_template(url_template, page_no=1, page_size=page_size, date="")
            if not base_url:
                continue

            for url in _candidate_bjzs_urls(base_url):
                try:
                    await self._before_http_request()
                    async with self.session.get(url, headers=headers) as response:
                        if response.status != 200:
                            LOGGER.warning(
                                "比赛列表请求失败 状态=%s 地址=%s",
                                response.status,
                                url,
                            )
                            continue
                        body = await response.text()
                except Exception:
                    LOGGER.warning("比赛列表请求异常 地址=%s", url, exc_info=True)
                    continue

                if _is_rate_limited_page(body):
                    self._mark_rate_limited()
                    LOGGER.warning("比赛列表触发频率限制，进入冷却期后再试")
                    return matches

                if _is_access_verification_page(body):
                    LOGGER.error(
                        "被验证页拦截 地址=%s；请在config.request_cookie填写已验证Cookie",
                        url,
                    )
                    return matches

                if "</html" in body.lower():
                    html_items = _extract_zgzcw_match_items_from_html(body)
                    for normalized in html_items:
                        match_id = normalized["match_id"]
                        if match_id in seen_match_ids:
                            continue
                        seen_match_ids.add(match_id)
                        matches.append(normalized)
                        if len(matches) >= limit:
                            return matches
                    if html_items:
                        break

                payload = _parse_payload(body)
                raw_items = _extract_match_items(payload)
                for item in raw_items:
                    normalized = _normalize_match_item(item)
                    if not normalized:
                        continue
                    match_id = normalized["match_id"]
                    if match_id in seen_match_ids:
                        continue
                    seen_match_ids.add(match_id)
                    matches.append(normalized)
                    if len(matches) >= limit:
                        return matches
            break

        return matches

    def normalize_odds_data(self, raw_json: dict[str, Any], match_id: str) -> MatchOdds:
        base_data = raw_json.get("result") or raw_json.get("data") or raw_json
        if isinstance(base_data, dict) and isinstance(base_data.get("value"), dict):
            base_data = base_data["value"]

        match_data = base_data if isinstance(base_data, dict) else {}
        odds_data = match_data
        match_result_list = match_data.get("matchResultList")
        if isinstance(match_result_list, list) and match_result_list:
            first_item = match_result_list[0]
            if isinstance(first_item, dict):
                odds_data = first_item

        home_team = _pick_str(
            odds_data,
            ["h_cn_abbr", "h_cn", "home_team", "homeTeam", "hostName", "host_name", "homeTeamAllName"],
            "",
        )
        if not home_team:
            home_team = _pick_str(match_data, ["homeTeam", "homeTeamAllName"], "")
        away_team = _pick_str(
            odds_data,
            ["a_cn_abbr", "a_cn", "away_team", "awayTeam", "guestName", "guest_name", "awayTeamAllName"],
            "",
        )
        if not away_team:
            away_team = _pick_str(match_data, ["awayTeam", "awayTeamAllName"], "")
        kickoff_time = _pick_str(
            odds_data,
            ["match_time", "matchTime", "start_time", "sale_end_time", "kickoff_time", "matchDate", "matchTime"],
            "",
        )
        if not kickoff_time:
            kickoff_time = _pick_str(match_data, ["matchDate", "matchTime"], "")
        match_status = _pick_int(odds_data, ["match_status", "status", "sale_status", "matchStatus"], default=0)
        if match_status == 0:
            match_status = _pick_int(match_data, ["matchStatus", "status"], default=0)

        # Support multiple API variants for standard odds.
        win_odds = _pick_float(odds_data, ["had_w", "h", "win", "win_odds"], default=0.0)
        draw_odds = _pick_float(odds_data, ["had_d", "d", "draw", "draw_odds"], default=0.0)
        lose_odds = _pick_float(odds_data, ["had_l", "a", "lose", "lose_odds"], default=0.0)

        handicap = _pick_float(odds_data, ["hhad_goal", "goalLine", "rq", "handicap"], default=0.0)
        handicap_win_odds = _pick_float(
            odds_data,
            ["hhad_h", "hhad_w", "let_win", "handicap_win_odds"],
            default=0.0,
        )
        handicap_draw_odds = _pick_float(
            odds_data,
            ["hhad_d", "let_draw", "handicap_draw_odds"],
            default=0.0,
        )
        handicap_lose_odds = _pick_float(
            odds_data,
            ["hhad_a", "hhad_l", "let_lose", "handicap_lose_odds"],
            default=0.0,
        )

        fetched_at = datetime.now(timezone.utc).isoformat()
        return MatchOdds(
            match_id=match_id,
            home_team=home_team,
            away_team=away_team,
            kickoff_time=kickoff_time,
            match_status=match_status,
            win_odds=win_odds,
            draw_odds=draw_odds,
            lose_odds=lose_odds,
            handicap=handicap,
            handicap_win_odds=handicap_win_odds,
            handicap_draw_odds=handicap_draw_odds,
            handicap_lose_odds=handicap_lose_odds,
            fetched_at=fetched_at,
        )

    async def compare_and_decide(self, match_id: str, new_data: MatchOdds) -> list[dict[str, Any]]:
        key = f"{self.config['redis_key_prefix']}{match_id}"
        old_data: Optional[MatchOdds] = None

        old_json: Optional[str] = None
        if self.redis_client:
            try:
                old_json = await self.redis_client.get(key)
            except Exception:
                LOGGER.warning("Redis读取失败，改用本地缓存", exc_info=True)

        if old_json:
            old_dict = json.loads(old_json)
            old_data = MatchOdds(**old_dict)
        else:
            old_data = self._local_cache.get(match_id)
            if not old_data:
                await self._save_latest_data(match_id, key, new_data)
                return []

        changes: list[dict[str, Any]] = []
        threshold = self.config["bonus_change_threshold"]

        for field in ODDS_FIELDS:
            old_value = float(getattr(old_data, field))
            new_value = float(getattr(new_data, field))
            if abs(new_value - old_value) >= threshold:
                changes.append({"field": field, "old": old_value, "new": new_value})

        if new_data.match_status != old_data.match_status:
            changes.append(
                {
                    "field": "match_status",
                    "old": old_data.match_status,
                    "new": new_data.match_status,
                }
            )

        await self._save_latest_data(match_id, key, new_data)
        return changes

    async def _save_latest_data(self, match_id: str, key: str, data: MatchOdds) -> None:
        payload = json.dumps(asdict(data), ensure_ascii=False)
        self._local_cache[match_id] = data
        if not self.redis_client:
            return
        try:
            await self.redis_client.set(key, payload)
        except Exception:
            LOGGER.warning("写入Redis失败，已仅保留内存缓存", exc_info=True)

    async def send_alert(
        self,
        match_id: str,
        home_team: str,
        away_team: str,
        changes: list[dict[str, Any]],
    ) -> bool:
        if not changes:
            return True
        if not self.session:
            raise RuntimeError("HTTP session not initialized")

        notify_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        lines = [f"⚽ 竞彩赔率变动通知 | {home_team} vs {away_team} ({match_id})", f"变动时间: {notify_time}"]
        for item in changes:
            field = item["field"]
            if field == "match_status":
                old_label = STATUS_MAP.get(int(item["old"]), str(item["old"]))
                new_label = STATUS_MAP.get(int(item["new"]), str(item["new"]))
                lines.append(f"比赛状态: {old_label} -> {new_label}")
                continue
            lines.append(f"{field}: {item['old']} -> {item['new']}")
        lines.append("请及时关注官方页面")
        message = "\n".join(lines)

        webhook_url = self.config["webhook_url"]
        if not webhook_url:
            LOGGER.debug("未配置webhook，告警内容如下:\n%s", message)
            return True

        payload = {"msgtype": "text", "text": {"content": message}}
        try:
            async with self.session.post(webhook_url, json=payload) as response:
                if response.status < 300:
                    LOGGER.info("告警发送成功 比赛=%s", match_id)
                    return True
                LOGGER.error("告警发送失败 比赛=%s 状态=%s", match_id, response.status)
                return False
        except Exception:
            LOGGER.error("告警发送异常 比赛=%s", match_id, exc_info=True)
            return False

    async def monitor_single_match(
        self, match_id: str, preloaded_page: Optional[str] = None
    ) -> None:
        raw_data = await self.fetch_match_odds(match_id, preloaded_page=preloaded_page)
        if not raw_data:
            LOGGER.error("本轮跳过 比赛=%s（抓取结果为空）", match_id)
            return

        try:
            normalized = self.normalize_odds_data(raw_data, match_id)
        except Exception:
            LOGGER.error("数据解析失败 比赛=%s", match_id, exc_info=True)
            return

        await self._ensure_opening_seeded(match_id)
        history = await self._load_history(match_id)
        previous_data = history[-1] if history else await self._load_previous_data(match_id)
        history_for_prediction = history.copy()
        if not history_for_prediction or not _same_market_snapshot(history_for_prediction[-1], normalized):
            history_for_prediction.append(normalized)

        changes = await self.compare_and_decide(match_id, normalized)
        await self._append_history(match_id, normalized)
        first_print = match_id not in self._initial_logged_matches
        should_print = bool(changes) or first_print
        if self.config.get("predict_on_change_only", True) and not should_print:
            return
        if first_print:
            self._initial_logged_matches.add(match_id)

        match_name = _match_display_name(
            normalized.home_team,
            normalized.away_team,
            match_id,
            fallback_name=self._configured_match_name(match_id),
        )
        prediction = _predict_by_odds(
            normalized,
            previous=previous_data,
            history=history_for_prediction,
            weights=self.config.get("prediction_weights", DEFAULT_PREDICTION_WEIGHTS),
        )
        poisson = _predict_poisson(normalized)
        fused = _fuse_predictions(
            poisson=poisson,
            odds_prediction=prediction,
            weights=self.config.get("fusion_weights", DEFAULT_FUSION_WEIGHTS),
        )
        change_count = len(changes)

        if prediction and poisson and fused:
            LOGGER.info(
                "比赛=%s | 泊松=%s(%.2f%%) 赔率=%s(%.2f%%) 融合=%s(%.2f%%) | 比分(泊松)=%s 比分(赔率)=%s 比分(融合)=%s | 让球=%s 半全场=%s | 盘口变化=%s",
                match_name,
                poisson["best_label"],
                poisson["best_prob"] * 100,
                prediction["domestic_best_label"],
                prediction["domestic_best_prob"] * 100,
                fused["best_label"],
                fused["best_prob"] * 100,
                poisson["score_pred"],
                prediction["score_pred"],
                fused["score_pred"],
                prediction["handicap_pred"],
                prediction["half_full_pred"],
                change_count,
            )
        else:
            LOGGER.warning("概率预测失败 比赛=%s（盘水无效）", match_name)

        if changes:
            await self.send_alert(
                match_id=match_id,
                home_team=normalized.home_team,
                away_team=normalized.away_team,
                changes=changes,
            )

    async def _load_previous_data(self, match_id: str) -> Optional[MatchOdds]:
        key = f"{self.config['redis_key_prefix']}{match_id}"
        old_json: Optional[str] = None
        if self.redis_client:
            try:
                old_json = await self.redis_client.get(key)
            except Exception:
                LOGGER.debug("读取Redis历史数据失败，尝试本地缓存")

        if old_json:
            try:
                return MatchOdds(**json.loads(old_json))
            except Exception:
                LOGGER.debug("Redis历史数据格式异常，忽略该场历史数据")
                return None
        return self._local_cache.get(match_id)

    async def _load_history(self, match_id: str) -> list[MatchOdds]:
        if match_id in self._history_cache:
            return self._history_cache[match_id].copy()

        key = f"{self.config['redis_key_prefix']}history:{match_id}"
        raw: Optional[str] = None
        if self.redis_client:
            try:
                raw = await self.redis_client.get(key)
            except Exception:
                LOGGER.debug("读取Redis历史盘口失败，使用本地历史缓存")

        history: list[MatchOdds] = []
        if raw:
            try:
                decoded = json.loads(raw)
                if isinstance(decoded, list):
                    for item in decoded:
                        if isinstance(item, dict):
                            history.append(MatchOdds(**item))
            except Exception:
                LOGGER.debug("Redis历史盘口格式异常，忽略该场历史")

        self._history_cache[match_id] = history
        return history.copy()

    async def _append_history(self, match_id: str, current: MatchOdds) -> None:
        history = await self._load_history(match_id)
        if history and _same_market_snapshot(history[-1], current):
            return

        history.append(current)
        max_points = int(self.config.get("history_max_points", DEFAULT_HISTORY_MAX_POINTS))
        if len(history) > max_points:
            history = history[-max_points:]
        self._history_cache[match_id] = history

        if not self.redis_client:
            return
        key = f"{self.config['redis_key_prefix']}history:{match_id}"
        try:
            payload = json.dumps([asdict(item) for item in history], ensure_ascii=False)
            await self.redis_client.set(key, payload)
        except Exception:
            LOGGER.debug("写入Redis历史盘口失败，保留内存历史")

    async def _before_http_request(self) -> None:
        now = time.monotonic()
        if now < self._rate_limited_until_monotonic:
            await asyncio.sleep(self._rate_limited_until_monotonic - now)
            now = time.monotonic()

        min_interval = float(self.config.get("request_min_interval_seconds", DEFAULT_REQUEST_MIN_INTERVAL_SECONDS))
        elapsed = now - self._last_http_request_monotonic
        if self._last_http_request_monotonic > 0 and elapsed < min_interval:
            await asyncio.sleep(min_interval - elapsed)
        self._last_http_request_monotonic = time.monotonic()

    def _mark_rate_limited(self) -> None:
        cooldown = int(self.config.get("rate_limit_cooldown_seconds", DEFAULT_RATE_LIMIT_COOLDOWN_SECONDS))
        self._rate_limited_until_monotonic = max(
            self._rate_limited_until_monotonic,
            time.monotonic() + cooldown,
        )

    async def _ensure_opening_seeded(self, match_id: str) -> None:
        if self._opening_backfill_blocked:
            return
        if match_id in self._opening_seeded_matches:
            return

        existing = await self._load_history(match_id)

        if not self.session:
            return

        lookback_days = int(self.config.get("opening_lookback_days", DEFAULT_OPENING_LOOKBACK_DAYS))
        base_template = self.config.get(
            "match_list_api_url_template",
            DEFAULT_MATCH_LIST_API_URL_TEMPLATE,
        )
        base_url = _build_url_template(base_template, page_no=1, page_size=30, date="")
        if not base_url:
            self._opening_seeded_matches.add(match_id)
            return

        headers = _build_bjzs_headers(self.config.get("request_cookie", ""))
        seeded: list[MatchOdds] = []
        for issue in _issue_dates_oldest_first(lookback_days):
            sep = "&" if "?" in base_url else "?"
            url = f"{base_url}{sep}issue={issue}"
            try:
                await self._before_http_request()
                async with self.session.get(url, headers=headers) as response:
                    if response.status != 200:
                        continue
                    body = await response.text()
            except Exception:
                continue

            if _is_rate_limited_page(body):
                self._mark_rate_limited()
                LOGGER.warning("初盘回补触发频率限制，已进入冷却期")
                break
            if _is_access_verification_page(body):
                LOGGER.warning("初盘回补被验证页拦截，已跳过本轮回补（请更新request_cookie）")
                self._opening_backfill_blocked = True
                break
            if "</html" not in body.lower():
                continue

            snapshot = _match_odds_from_issue_html(body, match_id, issue)
            if not snapshot:
                continue
            if seeded and _same_market_snapshot(seeded[-1], snapshot):
                continue
            seeded.append(snapshot)

        if seeded:
            merged = _merge_histories(existing, seeded)
            max_points = int(self.config.get("history_max_points", DEFAULT_HISTORY_MAX_POINTS))
            if len(merged) > max_points:
                merged = merged[-max_points:]
            self._history_cache[match_id] = merged
            if self.redis_client:
                key = f"{self.config['redis_key_prefix']}history:{match_id}"
                try:
                    payload = json.dumps([asdict(item) for item in merged], ensure_ascii=False)
                    await self.redis_client.set(key, payload)
                except Exception:
                    LOGGER.debug("写入合并后的初盘历史失败，保留内存历史")
            LOGGER.info(
                "已回补初盘序列 比赛=%s 新增点数=%s 总点数=%s",
                match_id,
                len(seeded),
                len(merged),
            )

        self._opening_seeded_matches.add(match_id)

    async def run(self) -> None:
        if not self.monitored_matches:
            LOGGER.warning("未配置监控比赛，程序空转")
            return

        await self.init()
        LOGGER.info("监控已启动，共%s场比赛", len(self.monitored_matches))
        try:
            while not self._stopping.is_set():
                tasks: list[tuple[str, asyncio.Future[Any] | asyncio.Task[Any] | Any]] = []
                market_page = await self.fetch_market_page_once()
                for item in self.monitored_matches:
                    match_id = str(item.get("match_id", "")).strip()
                    if not match_id:
                        LOGGER.warning("已忽略空match_id配置: %s", item)
                        continue
                    if not match_id.isdigit():
                        LOGGER.warning("已忽略非法match_id（必须是数字）: %s", match_id)
                        continue
                    tasks.append((match_id, self.monitor_single_match(match_id, preloaded_page=market_page)))

                if tasks:
                    match_ids = [match_id for match_id, _ in tasks]
                    coroutines = [coro for _, coro in tasks]
                    results = await asyncio.gather(*coroutines, return_exceptions=True)
                    for idx, result in enumerate(results):
                        if isinstance(result, Exception):
                            LOGGER.error("本轮任务异常 比赛=%s 错误=%s", match_ids[idx], result)
                await asyncio.sleep(self.config["fetch_interval"])
        except asyncio.CancelledError:
            LOGGER.info("监控任务已取消")
        finally:
            await self.close()
            LOGGER.info("程序已停止")

    def request_stop(self) -> None:
        self._stopping.set()

    def _configured_match_name(self, match_id: str) -> str:
        for item in self.monitored_matches:
            candidate = str(item.get("match_id", "")).strip()
            if candidate != match_id:
                continue
            name = str(item.get("name", "")).strip()
            if name and not name.startswith("bjzs-"):
                return name
            return ""
        return ""


def load_config(config_path: Path) -> dict[str, Any]:
    text = config_path.read_text(encoding="utf-8")
    if config_path.suffix.lower() in {".yaml", ".yml"}:
        if yaml is None:
            raise RuntimeError("PyYAML is required for YAML config files.")
        data = yaml.safe_load(text)
    else:
        data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("Config root must be an object.")
    return data


def build_monitor_from_config(config: dict[str, Any]) -> SportteryOddsMonitor:
    redis_cfg = config.get("redis", {})
    return SportteryOddsMonitor(
        redis_host=redis_cfg.get("host", DEFAULT_REDIS_HOST),
        redis_port=int(redis_cfg.get("port", DEFAULT_REDIS_PORT)),
        redis_db=int(redis_cfg.get("db", DEFAULT_REDIS_DB)),
        redis_password=redis_cfg.get("password", DEFAULT_REDIS_PASSWORD),
        fetch_interval=int(config.get("fetch_interval", DEFAULT_FETCH_INTERVAL)),
        request_timeout=int(config.get("request_timeout", DEFAULT_REQUEST_TIMEOUT)),
        retry_times=int(config.get("retry_times", DEFAULT_RETRY_TIMES)),
        retry_wait=int(config.get("retry_wait", DEFAULT_RETRY_WAIT)),
        bonus_change_threshold=float(
            config.get("bonus_change_threshold", DEFAULT_BONUS_CHANGE_THRESHOLD)
        ),
        redis_key_prefix=config.get("redis_key_prefix", DEFAULT_REDIS_KEY_PREFIX),
        webhook_url=config.get("webhook_url", ""),
        monitored_matches=config.get("monitored_matches", []),
        api_url_template=config.get("api_url_template", DEFAULT_API_URL_TEMPLATE),
        api_url_templates=config.get("api_url_templates", DEFAULT_API_URL_TEMPLATES),
        match_list_api_url_template=config.get(
            "match_list_api_url_template",
            DEFAULT_MATCH_LIST_API_URL_TEMPLATE,
        ),
        match_list_api_url_templates=config.get(
            "match_list_api_url_templates",
            DEFAULT_MATCH_LIST_API_URL_TEMPLATES,
        ),
        request_cookie=config.get("request_cookie", DEFAULT_REQUEST_COOKIE),
        predict_on_change_only=bool(
            config.get("predict_on_change_only", DEFAULT_PREDICT_ON_CHANGE_ONLY)
        ),
        history_max_points=int(config.get("history_max_points", DEFAULT_HISTORY_MAX_POINTS)),
        opening_lookback_days=int(config.get("opening_lookback_days", DEFAULT_OPENING_LOOKBACK_DAYS)),
        request_min_interval_seconds=float(
            config.get("request_min_interval_seconds", DEFAULT_REQUEST_MIN_INTERVAL_SECONDS)
        ),
        rate_limit_cooldown_seconds=int(
            config.get("rate_limit_cooldown_seconds", DEFAULT_RATE_LIMIT_COOLDOWN_SECONDS)
        ),
        prediction_weights=config.get("prediction_weights", DEFAULT_PREDICTION_WEIGHTS),
        fusion_weights=config.get("fusion_weights", DEFAULT_FUSION_WEIGHTS),
    )


def setup_logging(level_name: str) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )


async def async_main() -> None:
    parser = argparse.ArgumentParser(description="足彩网竞彩赔率监控")
    parser.add_argument(
        "--config",
        type=Path,
        default=Path("config.json"),
        help="配置文件路径（支持 .json/.yaml/.yml）",
    )
    parser.add_argument(
        "--list-matches",
        action="store_true",
        help="仅打印当前可选比赛及match_id，不启动监控",
    )
    parser.add_argument(
        "--list-limit",
        type=int,
        default=30,
        help="打印候选比赛数量上限（默认30）",
    )
    args = parser.parse_args()

    if not args.config.exists():
        raise FileNotFoundError(f"Config file not found: {args.config}")

    config = load_config(args.config)
    setup_logging(config.get("log_level", "INFO"))
    monitor = build_monitor_from_config(config)

    if args.list_matches:
        await monitor.init()
        try:
            matches = await monitor.fetch_available_matches(limit=max(1, args.list_limit))
            _log_available_matches(matches)
        finally:
            await monitor.close()
        return

    configured_match_ids = [
        str(item.get("match_id", "")).strip() for item in config.get("monitored_matches", []) if isinstance(item, dict)
    ]
    invalid_match_ids = [item for item in configured_match_ids if (not item) or (not item.isdigit())]
    if invalid_match_ids:
        LOGGER.warning("配置中存在非法match_id: %s", invalid_match_ids)
        LOGGER.warning("请先执行 --list-matches 选择数字match_id，再启动监控")
        await monitor.init()
        try:
            matches = await monitor.fetch_available_matches(limit=20)
            _log_available_matches(matches)
        finally:
            await monitor.close()
        return

    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    def _signal_handler() -> None:
        LOGGER.info("收到停止信号，准备退出")
        monitor.request_stop()
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _signal_handler)
        except NotImplementedError:
            # Windows compatibility for event loop implementations
            signal.signal(sig, lambda *_: _signal_handler())

    monitor_task = asyncio.create_task(monitor.run())
    stop_task = asyncio.create_task(stop_event.wait())
    await asyncio.wait([monitor_task, stop_task], return_when=asyncio.FIRST_COMPLETED)

    if not monitor_task.done():
        monitor.request_stop()
        await monitor_task
    if not stop_task.done():
        stop_task.cancel()


def main() -> None:
    try:
        asyncio.run(async_main())
    except KeyboardInterrupt:
        LOGGER.info("收到键盘中断，程序退出")


def _pick_str(data: dict[str, Any], keys: list[str], default: str) -> str:
    for key in keys:
        value = data.get(key)
        if value is not None and value != "":
            return str(value)
    LOGGER.debug("字符串字段缺失: %s", keys)
    return default


def _pick_float(data: dict[str, Any], keys: list[str], default: float) -> float:
    for key in keys:
        value = data.get(key)
        if value in (None, ""):
            continue
        try:
            return float(value)
        except (TypeError, ValueError):
            LOGGER.debug("浮点转换失败 字段=%s 值=%r", key, value)
    LOGGER.debug("浮点字段缺失: %s", keys)
    return default


def _pick_int(data: dict[str, Any], keys: list[str], default: int) -> int:
    for key in keys:
        value = data.get(key)
        if value in (None, ""):
            continue
        try:
            return int(value)
        except (TypeError, ValueError):
            LOGGER.debug("整数转换失败 字段=%s 值=%r", key, value)
    LOGGER.debug("整数字段缺失: %s", keys)
    return default


def _parse_payload(text: str) -> dict[str, Any]:
    stripped = text.strip()
    if not stripped:
        raise ValueError("Empty response body")

    try:
        payload = json.loads(stripped)
    except json.JSONDecodeError:
        # Some legacy endpoints may return JSONP: callback({...});
        start = stripped.find("{")
        end = stripped.rfind("}")
        if start < 0 or end <= start:
            raise
        payload = json.loads(stripped[start : end + 1])

    if not isinstance(payload, dict):
        raise ValueError("Unexpected response payload type")
    return payload


def _extract_match_items(payload: dict[str, Any]) -> list[dict[str, Any]]:
    keys = ("matchInfoList", "matchResult", "matchResultList", "list", "matches")
    containers: list[Any] = [payload]
    for top_key in ("value", "result", "data"):
        value = payload.get(top_key)
        if value is not None:
            containers.append(value)

    for container in containers:
        if isinstance(container, list):
            items = [item for item in container if isinstance(item, dict)]
            if items:
                return items
            continue
        if not isinstance(container, dict):
            continue
        for key in keys:
            value = container.get(key)
            if isinstance(value, list):
                items = [item for item in value if isinstance(item, dict)]
                if items:
                    return items
    return []


def _build_bjzs_headers(cookie: str = "") -> dict[str, str]:
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json,text/plain,*/*",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "Referer": "https://plzx.zgzcw.com/",
        "Origin": "https://plzx.zgzcw.com",
    }
    if cookie:
        headers["Cookie"] = cookie
    return headers


def _is_access_verification_page(text: str) -> bool:
    compact = text.lower()
    return ("access verification" in compact) or ("点击获得验证码" in text)


def _is_rate_limited_page(text: str) -> bool:
    return "请求过于频繁" in text


def _normalize_match_item(item: dict[str, Any]) -> Optional[dict[str, str]]:
    match_id = _pick_any(item, ["matchId", "match_id", "id"], "")
    if not match_id or not match_id.isdigit():
        return None

    home_team = _pick_any(item, ["homeTeamAbbName", "homeTeam", "homeTeamAllName"], "")
    away_team = _pick_any(item, ["awayTeamAbbName", "awayTeam", "awayTeamAllName"], "")
    league_name = _pick_any(item, ["leagueAbbName", "leagueAllName", "leagueName", "league"], "")
    match_num = _pick_any(item, ["matchNumStr", "matchNum", "match_number"], "")
    match_date = _pick_any(item, ["matchDate", "match_date"], "")
    match_time = _pick_any(item, ["matchTime", "startTime", "start_time"], "")
    kickoff_time = " ".join(part for part in [match_date, match_time] if part).strip()

    return {
        "match_id": match_id,
        "match_num": match_num,
        "home_team": home_team,
        "away_team": away_team,
        "league_name": league_name,
        "kickoff_time": kickoff_time,
    }


def _pick_any(data: dict[str, Any], keys: list[str], default: str) -> str:
    for key in keys:
        value = data.get(key)
        if value is not None and value != "":
            return str(value)
    return default


def _log_available_matches(matches: list[dict[str, str]]) -> None:
    if not matches:
        LOGGER.warning("未获取到可用比赛（可能被验证页拦截）")
        return

    LOGGER.info("已获取可用比赛数: %s", len(matches))
    for idx, item in enumerate(matches, start=1):
        LOGGER.info(
            "[%02d] match_id=%s | %s vs %s | %s | %s | %s",
            idx,
            item.get("match_id", ""),
            item.get("home_team", ""),
            item.get("away_team", ""),
            item.get("league_name", ""),
            item.get("kickoff_time", ""),
            item.get("match_num", ""),
        )


def _parse_bjzs_match_page(text: str, match_id: str) -> Optional[dict[str, Any]]:
    compact = re.sub(r"\s+", " ", text)
    item = _extract_bjzs_item_for_match(compact, match_id)
    if not item:
        return None

    return {
        "data": {
            "match_id": match_id,
            "home_team": item.get("home_team", ""),
            "away_team": item.get("away_team", ""),
            "kickoff_time": item.get("kickoff_time", ""),
            "status": 1,
            "win_odds": float(item.get("win_odds", 0)),
            "draw_odds": float(item.get("draw_odds", 0)),
            "lose_odds": float(item.get("lose_odds", 0)),
            "handicap": 0,
            "handicap_win_odds": 0,
            "handicap_draw_odds": 0,
            "handicap_lose_odds": 0,
        }
    }


def _extract_zgzcw_match_items_from_html(text: str) -> list[dict[str, str]]:
    compact = re.sub(r"\s+", " ", text)
    id_matches = re.findall(r"fenxi\.zgzcw\.com/(\d+)/bjop", compact, flags=re.IGNORECASE)
    if not id_matches:
        id_matches = re.findall(r"/(\d{6,})/bjop", compact)
    if not id_matches:
        id_matches = re.findall(
            r'"(?:playId|matchId|match_id|id)"\s*:\s*"?(?P<mid>\d{6,10})"?',
            compact,
            flags=re.IGNORECASE,
        )
    if not id_matches:
        id_matches = re.findall(r"\b(\d{7})\b", compact)

    unique_ids: list[str] = []
    seen: set[str] = set()
    for mid in id_matches:
        if mid in seen:
            continue
        seen.add(mid)
        unique_ids.append(mid)

    global_team_pairs = _extract_team_pairs(compact)
    items: list[dict[str, str]] = []
    for idx, mid in enumerate(unique_ids, start=1):
        item = _extract_bjzs_item_for_match(compact, mid)
        if not item and idx - 1 < len(global_team_pairs):
            pair = global_team_pairs[idx - 1]
            item = {
                "home_team": pair[0],
                "away_team": pair[1],
                "league_name": "",
                "kickoff_time": "",
            }
        items.append(
            {
                "match_id": mid,
                "match_num": str(idx),
                "home_team": item.get("home_team", "") if item else "",
                "away_team": item.get("away_team", "") if item else "",
                "league_name": item.get("league_name", "") if item else "",
                "kickoff_time": item.get("kickoff_time", "") if item else "",
            }
        )
    return items


def _first_group(text: str, patterns: list[str]) -> str:
    for pattern in patterns:
        matched = re.search(pattern, text, flags=re.IGNORECASE)
        if matched:
            value = matched.group(1).strip()
            if value:
                return value
    return ""


def _extract_named_odds(text: str, keys: list[str]) -> float:
    for key in keys:
        pattern = rf'"{re.escape(key)}"\s*:\s*"?(?:([0-9]+(?:\.[0-9]+)?))"?'
        matched = re.search(pattern, text, flags=re.IGNORECASE)
        if matched:
            try:
                return float(matched.group(1))
            except (TypeError, ValueError):
                continue
    return 0.0


def _first_odds_triplet(text: str) -> Optional[tuple[float, float, float]]:
    explicit_patterns = [
        r'"latest"\s*:\s*\{[^{}]{0,300}?"win"\s*:\s*"?(?P<w>\d+(?:\.\d+)?)"?[^{}]{0,100}?"eq"\s*:\s*"?(?P<d>\d+(?:\.\d+)?)"?[^{}]{0,100}?"lost"\s*:\s*"?(?P<l>\d+(?:\.\d+)?)"?',
        r'"win_odds"\s*:\s*"?(?P<w>\d+(?:\.\d+)?)"?[^{}]{0,120}"draw_odds"\s*:\s*"?(?P<d>\d+(?:\.\d+)?)"?[^{}]{0,120}"lose_odds"\s*:\s*"?(?P<l>\d+(?:\.\d+)?)"?',
    ]
    for pattern in explicit_patterns:
        matched = re.search(pattern, text, flags=re.IGNORECASE)
        if matched:
            return float(matched.group("w")), float(matched.group("d")), float(matched.group("l"))

    number_list = re.findall(r"\b\d+\.\d+\b", text)
    if len(number_list) < 3:
        return None
    # Fallback: use the first plausible 欧赔 triplet.
    for idx in range(len(number_list) - 2):
        try:
            w = float(number_list[idx])
            d = float(number_list[idx + 1])
            l = float(number_list[idx + 2])
        except ValueError:
            continue
        if 1.01 <= w <= 80 and 1.01 <= d <= 80 and 1.01 <= l <= 80:
            return (w, d, l)
    return None


def _extract_bjzs_item_for_match(text: str, match_id: str) -> Optional[dict[str, str | float]]:
    anchor = re.search(
        rf"(?P<block>.{{0,1000}}(?:fenxi\.zgzcw\.com/{re.escape(match_id)}/bjop|/{re.escape(match_id)}/bjop).{{0,2000}})",
        text,
        flags=re.IGNORECASE,
    )
    block = anchor.group("block") if anchor else text

    teams = _extract_team_pairs(block)
    home_team, away_team = ("", "")
    if teams:
        home_team, away_team = teams[0][0], teams[0][1]

    kickoff_time = _first_group(
        block,
        [
            r"([0-9]{4}-[0-9]{2}-[0-9]{2}\s+[0-9]{2}:[0-9]{2})",
            r"([0-9]{2}-[0-9]{2}\s+[0-9]{2}:[0-9]{2})",
        ],
    )
    league_name = _first_group(block, [r">(世界杯|欧冠|英超|西甲|德甲|意甲|法甲|中超|世俱杯|国际友谊|芬超)<"])
    odds = _first_odds_triplet(block) or _first_odds_triplet(text)
    if not odds:
        return None

    handicap = _first_group(
        block,
        [
            r'"(?:hhad_goal|goalLine|rq|handicap)"\s*:\s*"?(?:([-+]?\d+(?:\.\d+)?))"?',
            r"让球[^0-9\-+]*([-+]?\d+(?:\.\d+)?)",
        ],
    )
    handicap_value = float(handicap) if handicap not in ("", None) else 0.0

    asian_win = _extract_named_odds(block, ["hhad_h", "hhad_w", "let_win", "handicap_win_odds"])
    asian_draw = _extract_named_odds(block, ["hhad_d", "let_draw", "handicap_draw_odds"])
    asian_lose = _extract_named_odds(block, ["hhad_a", "hhad_l", "let_lose", "handicap_lose_odds"])

    return {
        "home_team": _clean_team_name(home_team),
        "away_team": _clean_team_name(away_team),
        "league_name": league_name,
        "kickoff_time": kickoff_time,
        "handicap": handicap_value,
        "handicap_win_odds": asian_win,
        "handicap_draw_odds": asian_draw,
        "handicap_lose_odds": asian_lose,
        "win_odds": odds[0],
        "draw_odds": odds[1],
        "lose_odds": odds[2],
    }


def _extract_team_pairs(text: str) -> list[tuple[str, str]]:
    plain = _strip_html_tags(text)
    patterns = [
        r"([\u4e00-\u9fffA-Za-z0-9\-\.\(\)]+)\s*(?:VS|vs|Vs|vS)\s*([\u4e00-\u9fffA-Za-z0-9\-\.\(\)]+)",
        r"([\u4e00-\u9fffA-Za-z0-9\-\.\(\)]+)\s*对阵\s*([\u4e00-\u9fffA-Za-z0-9\-\.\(\)]+)",
        r"([\u4e00-\u9fffA-Za-z0-9\-\.\(\)]+)\s*-\s*([\u4e00-\u9fffA-Za-z0-9\-\.\(\)]+)",
    ]
    results: list[tuple[str, str]] = []
    seen: set[str] = set()
    for pattern in patterns:
        for home, away in re.findall(pattern, plain, flags=re.IGNORECASE):
            home_clean = _clean_team_name(home)
            away_clean = _clean_team_name(away)
            if not home_clean or not away_clean:
                continue
            key = f"{home_clean}|{away_clean}"
            if key in seen:
                continue
            seen.add(key)
            results.append((home_clean, away_clean))
    return results


def _strip_html_tags(text: str) -> str:
    no_script = re.sub(r"<script[^>]*>.*?</script>", " ", text, flags=re.IGNORECASE | re.DOTALL)
    no_style = re.sub(r"<style[^>]*>.*?</style>", " ", no_script, flags=re.IGNORECASE | re.DOTALL)
    no_tags = re.sub(r"<[^>]+>", " ", no_style)
    return re.sub(r"\s+", " ", no_tags).strip()


def _clean_team_name(name: str) -> str:
    token = (name or "").strip()
    if not token:
        return ""
    lower = token.lower()
    if lower in INVALID_TEAM_TOKENS:
        return ""
    if token.isdigit():
        return ""
    # Very short pure-ascii fragments are usually HTML residue, not team names.
    if len(token) <= 2 and re.fullmatch(r"[A-Za-z]+", token):
        return ""
    return token


def _predict_by_odds(
    data: MatchOdds,
    previous: Optional[MatchOdds] = None,
    history: Optional[list[MatchOdds]] = None,
    weights: Optional[dict[str, float]] = None,
) -> Optional[dict[str, float | str]]:
    odds_map = {
        "win": data.win_odds,
        "draw": data.draw_odds,
        "lose": data.lose_odds,
    }
    if any(value <= 0 for value in odds_map.values()):
        return None

    implied = {key: 1.0 / value for key, value in odds_map.items()}
    total = sum(implied.values())
    if total <= 0:
        return None
    euro_base_probs = {key: value / total for key, value in implied.items()}

    cfg = DEFAULT_PREDICTION_WEIGHTS.copy()
    if weights:
        for key, value in weights.items():
            if key in cfg:
                try:
                    cfg[key] = float(value)
                except (TypeError, ValueError):
                    pass
        # Backward compatibility: old single trend key
        if "trend_factor" in weights:
            try:
                legacy = float(weights["trend_factor"])
                cfg["euro_trend_factor"] = legacy
                cfg["asian_trend_factor"] = legacy
            except (TypeError, ValueError):
                pass

    euro_logits = {
        "win": math.log(max(euro_base_probs["win"], 1e-9)),
        "draw": math.log(max(euro_base_probs["draw"], 1e-9)),
        "lose": math.log(max(euro_base_probs["lose"], 1e-9)),
    }
    domestic_logits = dict(euro_logits)

    # 主场倾向（轻量）
    domestic_logits["win"] += cfg["home_advantage"]
    domestic_logits["lose"] -= cfg["home_advantage"]

    # 平局全局偏置
    domestic_logits["draw"] += cfg["draw_bias"]

    # 让球修正：主让(负数)增强主胜；主受让(正数)增强客胜
    handicap = data.handicap
    domestic_logits["win"] += (-handicap) * cfg["handicap_factor"]
    domestic_logits["lose"] -= (-handicap) * cfg["handicap_factor"]

    # 盘口变化趋势修正：支持“初盘到当前 + 最近变化”
    anchor = None
    if history and len(history) >= 2:
        anchor = history[0]
    if anchor:
        long_win = _odds_trend(anchor.win_odds, data.win_odds)
        long_draw = _odds_trend(anchor.draw_odds, data.draw_odds)
        long_lose = _odds_trend(anchor.lose_odds, data.lose_odds)
        if previous:
            recent_win = _odds_trend(previous.win_odds, data.win_odds)
            recent_draw = _odds_trend(previous.draw_odds, data.draw_odds)
            recent_lose = _odds_trend(previous.lose_odds, data.lose_odds)
            trend_win = 0.7 * long_win + 0.3 * recent_win
            trend_draw = 0.7 * long_draw + 0.3 * recent_draw
            trend_lose = 0.7 * long_lose + 0.3 * recent_lose
        else:
            trend_win, trend_draw, trend_lose = long_win, long_draw, long_lose

        euro_logits["win"] += trend_win * cfg["euro_trend_factor"]
        euro_logits["draw"] += trend_draw * cfg["euro_trend_factor"]
        euro_logits["lose"] += trend_lose * cfg["euro_trend_factor"]
        domestic_logits["win"] += trend_win * cfg["euro_trend_factor"]
        domestic_logits["draw"] += trend_draw * cfg["euro_trend_factor"]
        domestic_logits["lose"] += trend_lose * cfg["euro_trend_factor"]

        recent_asian_signal = _asian_trend_signal(previous, data) if previous else {"win": 0.0, "draw": 0.0, "lose": 0.0}
        long_asian_signal = _asian_trend_signal(anchor, data)
        asian_signal = {
            "win": 0.7 * long_asian_signal["win"] + 0.3 * recent_asian_signal["win"],
            "draw": 0.7 * long_asian_signal["draw"] + 0.3 * recent_asian_signal["draw"],
            "lose": 0.7 * long_asian_signal["lose"] + 0.3 * recent_asian_signal["lose"],
        }
        domestic_logits["win"] += asian_signal["win"] * cfg["asian_trend_factor"]
        domestic_logits["draw"] += asian_signal["draw"] * cfg["asian_trend_factor"]
        domestic_logits["lose"] += asian_signal["lose"] * cfg["asian_trend_factor"]
    elif previous:
        trend_win = _odds_trend(previous.win_odds, data.win_odds)
        trend_draw = _odds_trend(previous.draw_odds, data.draw_odds)
        trend_lose = _odds_trend(previous.lose_odds, data.lose_odds)
        euro_logits["win"] += trend_win * cfg["euro_trend_factor"]
        euro_logits["draw"] += trend_draw * cfg["euro_trend_factor"]
        euro_logits["lose"] += trend_lose * cfg["euro_trend_factor"]
        domestic_logits["win"] += trend_win * cfg["euro_trend_factor"]
        domestic_logits["draw"] += trend_draw * cfg["euro_trend_factor"]
        domestic_logits["lose"] += trend_lose * cfg["euro_trend_factor"]

        asian_signal = _asian_trend_signal(previous, data)
        domestic_logits["win"] += asian_signal["win"] * cfg["asian_trend_factor"]
        domestic_logits["draw"] += asian_signal["draw"] * cfg["asian_trend_factor"]
        domestic_logits["lose"] += asian_signal["lose"] * cfg["asian_trend_factor"]

    euro_probs = _softmax_probs(euro_logits)
    asian_probs = _asian_probs_from_current(data)
    domestic_probs = _softmax_probs(domestic_logits)

    euro_best_key = max(euro_probs, key=euro_probs.get)
    asian_best_key = max(asian_probs, key=asian_probs.get)
    domestic_best_key = max(domestic_probs, key=domestic_probs.get)

    score_pred = _predict_score(domestic_probs["win"], domestic_probs["draw"], domestic_probs["lose"])
    handicap_pred = _predict_handicap(data.handicap, domestic_probs["win"], domestic_probs["draw"], domestic_probs["lose"])
    half_full_pred = _predict_half_full(domestic_probs["win"], domestic_probs["draw"], domestic_probs["lose"])
    return {
        "euro_best_prob": euro_probs[euro_best_key],
        "euro_best_label": OUTCOME_LABELS.get(euro_best_key, euro_best_key),
        "asian_best_prob": asian_probs[asian_best_key],
        "asian_best_label": ASIAN_OUTCOME_LABELS.get(asian_best_key, asian_best_key),
        "domestic_best_prob": domestic_probs[domestic_best_key],
        "domestic_best_label": OUTCOME_LABELS.get(domestic_best_key, domestic_best_key),
        "domestic_win_prob": domestic_probs["win"],
        "domestic_draw_prob": domestic_probs["draw"],
        "domestic_lose_prob": domestic_probs["lose"],
        "score_pred": score_pred,
        "handicap_pred": handicap_pred,
        "half_full_pred": half_full_pred,
    }


def _predict_score(win_prob: float, draw_prob: float, lose_prob: float) -> str:
    total_goals = 2.4
    home_strength = win_prob + draw_prob * 0.5
    away_strength = lose_prob + draw_prob * 0.5
    home_goals = max(0, min(4, int(round(total_goals * home_strength))))
    away_goals = max(0, min(4, int(round(total_goals * away_strength))))

    if win_prob > lose_prob and home_goals <= away_goals:
        home_goals = min(4, away_goals + 1)
    elif lose_prob > win_prob and away_goals <= home_goals:
        away_goals = min(4, home_goals + 1)
    elif abs(win_prob - lose_prob) < 0.08:
        home_goals = away_goals = 1 if draw_prob < 0.34 else 0

    return f"{home_goals}-{away_goals}"


def _predict_handicap(handicap: float, win_prob: float, draw_prob: float, lose_prob: float) -> str:
    if handicap < 0:
        if win_prob >= 0.55:
            return "让胜"
        if win_prob >= 0.42 or draw_prob >= 0.3:
            return "让平"
        return "让负"
    if handicap > 0:
        if lose_prob >= 0.58 and handicap <= 0.5:
            return "让负"
        if lose_prob >= 0.5:
            return "让平"
        return "让胜"

    if win_prob >= max(draw_prob, lose_prob):
        return "让胜"
    if lose_prob >= max(win_prob, draw_prob):
        return "让负"
    return "让平"


def _predict_half_full(win_prob: float, draw_prob: float, lose_prob: float) -> str:
    if win_prob >= max(draw_prob, lose_prob):
        return "胜/胜" if win_prob >= 0.5 else "平/胜"
    if lose_prob >= max(win_prob, draw_prob):
        return "负/负" if lose_prob >= 0.5 else "平/负"
    return "平/平"


def _odds_trend(old_odds: float, new_odds: float) -> float:
    if old_odds <= 0 or new_odds <= 0:
        return 0.0
    # 赔率下降表示市场更看好该结果，取正信号；并做截断防止异常跳动。
    raw = (old_odds - new_odds) / old_odds
    return max(-0.25, min(0.25, raw))


def _softmax_probs(logits: dict[str, float]) -> dict[str, float]:
    max_logit = max(logits.values())
    exps = {k: math.exp(v - max_logit) for k, v in logits.items()}
    total = sum(exps.values())
    if total <= 0:
        return {"win": 1 / 3, "draw": 1 / 3, "lose": 1 / 3}
    return {k: v / total for k, v in exps.items()}


def _asian_trend_signal(previous: MatchOdds, current: MatchOdds) -> dict[str, float]:
    signal = {"win": 0.0, "draw": 0.0, "lose": 0.0}
    used = 0

    # 让球线变化：主队让球更深(更负)视为主队更强
    if previous.handicap != current.handicap:
        line_shift = max(-0.25, min(0.25, previous.handicap - current.handicap))
        signal["win"] += line_shift
        signal["lose"] -= line_shift
        used += 1

    # 亚盘盘水变化（如果有）
    asian_fields = (
        ("win", previous.handicap_win_odds, current.handicap_win_odds),
        ("draw", previous.handicap_draw_odds, current.handicap_draw_odds),
        ("lose", previous.handicap_lose_odds, current.handicap_lose_odds),
    )
    for key, old_value, new_value in asian_fields:
        if old_value > 0 and new_value > 0:
            signal[key] += _odds_trend(old_value, new_value)
            used += 1

    if used <= 0:
        return signal

    divisor = float(used)
    return {k: v / divisor for k, v in signal.items()}


def _asian_probs_from_current(data: MatchOdds) -> dict[str, float]:
    odds_map = {
        "win": data.handicap_win_odds,
        "draw": data.handicap_draw_odds,
        "lose": data.handicap_lose_odds,
    }
    valid_all = all(value > 0 for value in odds_map.values())
    if valid_all:
        implied = {key: 1.0 / value for key, value in odds_map.items()}
        total = sum(implied.values())
        if total > 0:
            return {key: value / total for key, value in implied.items()}

    # Fallback when亚盘三项盘水不完整：根据让球线构造粗略概率
    handicap = data.handicap
    base_win = 0.42 + (-handicap) * 0.18
    base_lose = 0.42 - (-handicap) * 0.18
    base_draw = 0.16
    raw = {
        "win": max(0.05, min(0.90, base_win)),
        "draw": max(0.05, min(0.70, base_draw)),
        "lose": max(0.05, min(0.90, base_lose)),
    }
    total = sum(raw.values())
    return {k: v / total for k, v in raw.items()}


def _same_market_snapshot(a: MatchOdds, b: MatchOdds) -> bool:
    return (
        abs(a.win_odds - b.win_odds) < 1e-9
        and abs(a.draw_odds - b.draw_odds) < 1e-9
        and abs(a.lose_odds - b.lose_odds) < 1e-9
        and abs(a.handicap - b.handicap) < 1e-9
        and abs(a.handicap_win_odds - b.handicap_win_odds) < 1e-9
        and abs(a.handicap_draw_odds - b.handicap_draw_odds) < 1e-9
        and abs(a.handicap_lose_odds - b.handicap_lose_odds) < 1e-9
    )


def _merge_histories(existing: list[MatchOdds], seeded: list[MatchOdds]) -> list[MatchOdds]:
    all_items = existing + seeded
    all_items.sort(key=lambda x: x.fetched_at)
    merged: list[MatchOdds] = []
    for item in all_items:
        if merged and _same_market_snapshot(merged[-1], item):
            continue
        merged.append(item)
    return merged


def _issue_dates_oldest_first(days: int) -> list[str]:
    today = datetime.now()
    dates = [
        (today - timedelta(days=offset)).strftime("%Y-%m-%d")
        for offset in range(days)
    ]
    dates.reverse()
    return dates


def _match_odds_from_issue_html(text: str, match_id: str, issue: str) -> Optional[MatchOdds]:
    compact = re.sub(r"\s+", " ", text)
    item = _extract_bjzs_item_for_match(compact, match_id)
    if not item:
        return None

    return MatchOdds(
        match_id=match_id,
        home_team=str(item.get("home_team", "")),
        away_team=str(item.get("away_team", "")),
        kickoff_time=str(item.get("kickoff_time", "")),
        match_status=1,
        win_odds=float(item.get("win_odds", 0.0)),
        draw_odds=float(item.get("draw_odds", 0.0)),
        lose_odds=float(item.get("lose_odds", 0.0)),
        handicap=float(item.get("handicap", 0.0)),
        handicap_win_odds=float(item.get("handicap_win_odds", 0.0)),
        handicap_draw_odds=float(item.get("handicap_draw_odds", 0.0)),
        handicap_lose_odds=float(item.get("handicap_lose_odds", 0.0)),
        fetched_at=f"{issue}T00:00:00+08:00",
    )


def _predict_poisson(data: MatchOdds) -> Optional[dict[str, float | str]]:
    odds_map = {"win": data.win_odds, "draw": data.draw_odds, "lose": data.lose_odds}
    if any(v <= 0 for v in odds_map.values()):
        return None

    implied = {k: 1.0 / v for k, v in odds_map.items()}
    total = sum(implied.values())
    if total <= 0:
        return None
    win_prob = implied["win"] / total
    draw_prob = implied["draw"] / total
    lose_prob = implied["lose"] / total

    strength_diff = win_prob - lose_prob
    expected_total_goals = 2.35 + min(0.45, max(-0.35, abs(strength_diff) * 0.6))
    handicap_shift = (-data.handicap) * 0.22
    home_lambda = expected_total_goals * (0.5 + 0.45 * strength_diff) + handicap_shift
    away_lambda = expected_total_goals - home_lambda
    home_lambda = max(0.2, min(3.8, home_lambda))
    away_lambda = max(0.2, min(3.8, away_lambda))

    max_goals = 6
    home_pmf = [_poisson_pmf(i, home_lambda) for i in range(max_goals + 1)]
    away_pmf = [_poisson_pmf(i, away_lambda) for i in range(max_goals + 1)]

    score_probs: dict[tuple[int, int], float] = {}
    win = draw = lose = 0.0
    for h in range(max_goals + 1):
        for a in range(max_goals + 1):
            p = home_pmf[h] * away_pmf[a]
            score_probs[(h, a)] = p
            if h > a:
                win += p
            elif h == a:
                draw += p
            else:
                lose += p

    s = win + draw + lose
    if s <= 0:
        return None
    win, draw, lose = win / s, draw / s, lose / s
    probs = {"win": win, "draw": draw, "lose": lose}
    best_key = max(probs, key=probs.get)
    best_score = max(score_probs, key=score_probs.get)

    return {
        "win_prob": win,
        "draw_prob": draw,
        "lose_prob": lose,
        "best_label": OUTCOME_LABELS.get(best_key, best_key),
        "best_prob": probs[best_key],
        "score_pred": f"{best_score[0]}-{best_score[1]}",
    }


def _poisson_pmf(k: int, lam: float) -> float:
    return math.exp(-lam) * (lam ** k) / math.factorial(k)


def _fuse_predictions(
    poisson: Optional[dict[str, float | str]],
    odds_prediction: Optional[dict[str, float | str]],
    weights: Optional[dict[str, float]] = None,
) -> Optional[dict[str, float | str]]:
    if not poisson or not odds_prediction:
        return None

    w = DEFAULT_FUSION_WEIGHTS.copy()
    if weights:
        for key, value in weights.items():
            if key in w:
                try:
                    w[key] = float(value)
                except (TypeError, ValueError):
                    pass
    wp = max(0.0, w["poisson"])
    wo = max(0.0, w["odds"])
    denom = wp + wo
    if denom <= 0:
        wp, wo, denom = 0.5, 0.5, 1.0
    wp, wo = wp / denom, wo / denom

    fused = {
        "win": wp * float(poisson["win_prob"]) + wo * float(odds_prediction["domestic_win_prob"]),
        "draw": wp * float(poisson["draw_prob"]) + wo * float(odds_prediction["domestic_draw_prob"]),
        "lose": wp * float(poisson["lose_prob"]) + wo * float(odds_prediction["domestic_lose_prob"]),
    }
    best_key = max(fused, key=fused.get)
    score = (
        str(odds_prediction.get("score_pred", ""))
        if wo >= wp
        else str(poisson.get("score_pred", ""))
    )
    return {
        "best_label": OUTCOME_LABELS.get(best_key, best_key),
        "best_prob": fused[best_key],
        "score_pred": score,
    }


def _match_display_name(home_team: str, away_team: str, match_id: str, fallback_name: str = "") -> str:
    home = home_team.strip() if home_team else ""
    away = away_team.strip() if away_team else ""
    if home or away:
        return f"{home or '主队'} vs {away or '客队'}"
    if fallback_name:
        return fallback_name
    return f"match_id={match_id}"


def _build_url_template(
    template: str,
    match_id: str = "",
    page_no: int = 1,
    page_size: int = 30,
    date: str = "",
) -> str:
    try:
        return template.format(
            match_id=match_id,
            page_no=page_no,
            page_size=page_size,
            date=date,
            timestamp=int(datetime.now().timestamp() * 1000),
        )
    except KeyError:
        return ""




def _candidate_bjzs_urls(base_url: str) -> list[str]:
    urls = [base_url]
    sep = "&" if "?" in base_url else "?"
    for day_offset in range(0, 10):
        issue = (datetime.now() - timedelta(days=day_offset)).strftime("%Y-%m-%d")
        urls.append(f"{base_url}{sep}issue={issue}")

    seen: set[str] = set()
    deduped: list[str] = []
    for url in urls:
        if url in seen:
            continue
        seen.add(url)
        deduped.append(url)
    return deduped


if __name__ == "__main__":
    main()
