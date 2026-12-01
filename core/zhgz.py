"""
周回跟踪 (zhgz)
=================
纯 Python 实现，手动启动/关闭「看榜」进行轮询采样，
「周回跟踪」连接正在运行的看榜实例，先返回当前玩家信息与已有统计，再持续盯周回。

数据来源: Moesekai (pjsk.moe) 实时排名 v2 API
  - 主域名（全部区服）: https://rks-n.pjsk.moe/api/public/v2/{region}/latest
  - 备用域名（镜像）  : https://rks-n.exmeaning.com/api/public/v2/{region}/latest
  - 注: 旧国服/韩服专用域名 rks-n-cn.exmeaning.com 已失效（522），仅作最后兜底
返回结构:
  {event_id, region, start_at, end_at, updated_at, user_ranking_status,
   is_event_aggregate, rankings: [{rank, score, name, userId, userCard,
   userProfile, profileHonors}, ...]}
  rankings 覆盖 前 100 名（连续）以及各分界线名次（200/300/.../200000）。
支持区服: cn (国服), jp (日服), tw (繁中), kr (韩服), en (国际服)
"""

import asyncio
import json
import logging
import time
import urllib.error
import urllib.request
from collections import deque
from typing import Awaitable, Callable

logger = logging.getLogger(__name__)

# ============================================================
# 配置
# ============================================================
# 全部区服共用同一套域名，按顺序尝试；旧国服/韩服专用域名已失效，放最后兜底
API_HOST_CANDIDATES: dict[str, list[str]] = {
    "cn": [
        "https://rks-n.pjsk.moe/api/public/v2",
        "https://rks-n.exmeaning.com/api/public/v2",
        "https://rks-n-cn.exmeaning.com/api/public/v2",
    ],
    "kr": [
        "https://rks-n.pjsk.moe/api/public/v2",
        "https://rks-n.exmeaning.com/api/public/v2",
        "https://rks-n-cn.exmeaning.com/api/public/v2",
    ],
    "jp": [
        "https://rks-n.pjsk.moe/api/public/v2",
        "https://rks-n.exmeaning.com/api/public/v2",
    ],
    "tw": [
        "https://rks-n.pjsk.moe/api/public/v2",
        "https://rks-n.exmeaning.com/api/public/v2",
    ],
    "en": [
        "https://rks-n.pjsk.moe/api/public/v2",
        "https://rks-n.exmeaning.com/api/public/v2",
    ],
}
API_HOST_BY_REGION: dict[str, str] = {
    region: hosts[0] for region, hosts in API_HOST_CANDIDATES.items()
}
API_BASE = "https://rks-n.pjsk.moe/api/public/v2/{region}/latest"

# 记录每个区服最近一次可用的域名，避免每次都从头重试
_WORKING_HOST: dict[str, str] = {}
API_PATH = "latest"
DEFAULT_REGION = "cn"
POLL_INTERVAL = 1.0          # 看榜轮询间隔（秒）
LAP_MIN_SCORE = 30000        # 周回判定阈值（分数增幅）
HISTORY_WINDOW = 3600        # 历史窗口（秒）
HISTORY_SAMPLE_INTERVAL = 5  # 历史快照最小记录间隔（秒）


# ============================================================
# API 获取
# ============================================================
def _candidate_base_urls(region: str) -> list[str]:
    """按优先级返回该区服可用的 API 域名（最近可用的排最前）"""
    hosts = list(API_HOST_CANDIDATES.get(region, []))
    if not hosts:
        hosts = [API_BASE.split("/{region}")[0].rsplit("/", 1)[0]]
    working = _WORKING_HOST.get(region)
    if working in hosts:
        hosts.remove(working)
        hosts.insert(0, working)
    return hosts


def resolve_api_url(region: str, api_base: str | None = None) -> str:
    """解析区服对应的排名 API 完整地址"""
    if api_base:
        if "{region}" in api_base:
            return api_base.format(region=region)
        return f"{api_base.rstrip('/')}/{region}/{API_PATH}"

    hosts = _candidate_base_urls(region)
    if not hosts:
        return API_BASE.format(region=region)
    return f"{hosts[0]}/{region}/{API_PATH}"


def _request_json(url: str) -> dict:
    req = urllib.request.Request(url)
    req.add_header("User-Agent", "Mozilla/5.0")
    req.add_header("Accept", "application/json")
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_latest_ranking_sync(
    region: str = DEFAULT_REGION, api_base: str | None = None
) -> dict:
    """同步获取指定区服的最新实时排名数据（域名失效时自动切换备用域名）"""
    if api_base:
        return _request_json(resolve_api_url(region, api_base))

    last_err: Exception | None = None
    for host in _candidate_base_urls(region):
        url = f"{host}/{region}/{API_PATH}"
        try:
            data = _request_json(url)
        except Exception as e:  # noqa: BLE001 - 逐个域名兜底，最后统一抛出
            last_err = e
            logger.debug("排名接口失败，尝试下一个域名: %s (%s)", url, e)
            continue
        _WORKING_HOST[region] = host
        return data

    if last_err is None:
        last_err = RuntimeError(f"没有可用的排名接口域名: region={region}")
    raise last_err


async def fetch_latest_ranking(
    region: str = DEFAULT_REGION, api_base: str | None = None
) -> dict:
    """异步获取指定区服的最新实时排名数据（线程池执行，避免阻塞事件循环）"""
    return await asyncio.to_thread(fetch_latest_ranking_sync, region, api_base)


def find_entry_by_rank(rankings: list, rank: int) -> dict | None:
    """根据排名找到对应玩家"""
    return next((e for e in rankings if e.get("rank") == rank), None)


def find_entry_by_uid(rankings: list, user_id: str) -> dict | None:
    """根据玩家 id 找到对应玩家"""
    if not user_id:
        return None
    return next((e for e in rankings if e.get("userId") == user_id), None)


def _parse_timestamp_sec(value) -> float | None:
    """将秒级或毫秒级时间戳统一转换为秒"""
    if isinstance(value, (int, float)) and value > 0:
        if value > 1e11:
            return float(value) / 1000.0
        return float(value)
    return None


def is_event_ended(data: dict, now_ts: float | None = None) -> bool:
    """判断活动是否已结束（进入结算期或已超过 end_at）"""
    if data.get("is_event_aggregate") is True:
        return True
    end_at_sec = _parse_timestamp_sec(data.get("end_at"))
    if end_at_sec is not None:
        current = now_ts if now_ts is not None else time.time()
        if current >= end_at_sec:
            return True
    return False


# ============================================================
# 格式化工具
# ============================================================
def format_lap_time(seconds: float) -> str:
    """将秒数格式化为 mm'ss\" 形式"""
    sec = max(0, int(seconds))
    return f"{sec // 60}'{sec % 60:02d}\""


def format_time(seconds: float) -> str:
    """将秒数格式化为 mm:ss"""
    sec = max(0, int(seconds))
    return f"{sec // 60}:{sec % 60:02d}"


def format_fetch_error(err: Exception | None) -> str:
    """格式化请求异常提示"""
    msg = f"获取排名失败惹…\n{err}"
    err_text = str(err)
    if any(
        k in err_text
        for k in (
            "525",
            "502",
            "503",
            "504",
            "SSL",
            "timed out",
            "timeout",
            "URLError",
            "getaddrinfo",
        )
    ):
        msg += "\n（数据源暂时不可用，请稍后再试）"
    return msg


# ============================================================
# 单个玩家采样状态（由看榜采样器维护）
# ============================================================
class PlayerState:
    """记录单个玩家的滚动历史快照与周回记录"""

    def __init__(self, user_id: str, name: str, rank: int, score: int, now_ts: float):
        self.user_id = user_id
        self.name = name[:12]
        self.rank = rank
        self.last_score = score
        self.last_lap_time = now_ts
        self.last_lap_interval: float | None = None
        self.last_score_diff: int = 0
        self.first_lap_done = False

        self.history: deque[tuple[float, int]] = deque([(now_ts, score)])
        # 周回段记录: (start_ts, end_ts, score_diff)
        self.laps: deque[tuple[float, float, int]] = deque()
        self._last_history_ts = now_ts

    def prune(self, now_ts: float):
        """清理超出历史窗口的数据"""
        cutoff = now_ts - HISTORY_WINDOW
        while self.history and self.history[0][0] < cutoff:
            self.history.popleft()
        while self.laps and self.laps[0][1] < cutoff:
            self.laps.popleft()

    def update(self, name: str, rank: int, score: int, now_ts: float) -> tuple[bool, int, float]:
        """更新玩家状态，返回 (是否新周回, 分数增幅, 周回耗时秒)"""
        self.name = name[:12] if name else self.name
        self.rank = rank

        score_diff = score - self.last_score
        is_new_lap = False
        lap_interval = 0.0

        # 定期或在分数变化时记录历史快照
        if score != self.last_score or (now_ts - self._last_history_ts) >= HISTORY_SAMPLE_INTERVAL:
            if not self.history or self.history[-1][1] != score or (now_ts - self._last_history_ts) >= HISTORY_SAMPLE_INTERVAL:
                self.history.append((now_ts, score))
                self._last_history_ts = now_ts

        if score_diff >= LAP_MIN_SCORE:
            if not self.first_lap_done:
                # 第一次分数跳变：标记起点，不计为周回
                self.first_lap_done = True
                self.last_lap_time = now_ts
                self.history.append((now_ts, score))
                self._last_history_ts = now_ts
            else:
                lap_start = self.last_lap_time
                lap_interval = now_ts - lap_start
                if lap_interval > 0:
                    self.laps.append((lap_start, now_ts, score_diff))
                self.last_lap_time = now_ts
                self.last_lap_interval = lap_interval
                self.last_score_diff = score_diff
                is_new_lap = True

        self.last_score = score
        self.prune(now_ts)
        return is_new_lap, score_diff, lap_interval

    def _compute_idle_threshold(self, recent_laps: list[tuple[float, float, int]]) -> float:
        """根据近期平均周回耗时动态计算停火判定阈值（5~10分钟）"""
        sample = recent_laps[-5:]
        durations = [e - s for s, e, _ in sample if e > s]
        if not durations:
            return 300.0
        avg_tau = sum(durations) / len(durations)
        return min(max(2.0 * avg_tau, 300.0), 600.0)

    def _compute_smooth_speed(self, window_sec: float, now_ts: float) -> int | None:
        """结合周回段连续化积分计算平滑时速（消除窗口边缘阶跃突兀）"""
        window_start = now_ts - window_sec
        recent_laps = list(self.laps)

        if recent_laps:
            idle_threshold = self._compute_idle_threshold(recent_laps)
            last_end = recent_laps[-1][1]
            since_last = max(0.0, now_ts - last_end)
            # 未超过停火阈值时，认为仍在正常打歌中，右边界取最后一次结算点避免结算前虚跌；
            # 超过停火阈值时，将停火空闲期计入分母，使时速平稳衰减。
            eff_end = last_end if since_last <= idle_threshold else now_ts

            total_pt = 0.0
            for s, e, diff in recent_laps:
                if e <= s:
                    continue
                ov_start = max(s, window_start)
                ov_end = min(e, eff_end)
                if ov_end > ov_start:
                    total_pt += (diff / (e - s)) * (ov_end - ov_start)

            eff_start = max(window_start, recent_laps[0][0])
            eff_span = eff_end - eff_start
            if eff_span > 0:
                return int(total_pt / eff_span * 3600)

        # 冷启动兜底：尚无完整周回段时退回快照首尾差
        pts = [(t, s) for t, s in self.history if t >= window_start]
        if len(pts) >= 2:
            span = pts[-1][0] - pts[0][0]
            if span > 0:
                return int((pts[-1][1] - pts[0][1]) / span * 3600)
        return None

    def _compute_instant_speed(self, now_ts: float) -> int | None:
        """计算瞬时时速：取最近最多3次周回加权速率，并对长时间停火做平滑衰减"""
        recent = [seg for seg in list(self.laps)[-3:] if seg[1] > seg[0]]
        if not recent:
            return None

        if len(recent) == 1:
            weights = (1.0,)
        elif len(recent) == 2:
            weights = (0.35, 0.65)
        else:
            weights = (0.2, 0.3, 0.5)

        weighted_rate = sum(
            w * (diff / (e - s)) for w, (s, e, diff) in zip(weights, recent)
        ) / sum(weights)

        idle_threshold = self._compute_idle_threshold(recent)
        since_last = max(0.0, now_ts - recent[-1][1])
        if since_last > idle_threshold:
            weighted_rate *= idle_threshold / since_last

        return int(weighted_rate * 3600)

    def compute_stats(self, now_ts: float) -> dict:
        """计算周回统计数据与平滑时速"""
        self.prune(now_ts)
        recent_laps = list(self.laps)
        stats: dict = {}

        # 多周回平均时间
        for n in (3, 5, 10):
            if len(recent_laps) >= n:
                n_laps = recent_laps[-n:]
                total = sum(e - s for s, e, _ in n_laps)
                stats[f"avg{n}"] = round(total / len(n_laps), 1)
            else:
                stats[f"avg{n}"] = None

        # 周回计数
        if recent_laps:
            stats["laps_1h"] = len(recent_laps)
            laps_20m = sum(1 for item in recent_laps if item[1] >= now_ts - 1200)
            stats["laps_20mx3"] = laps_20m * 3

        # 平滑时速（1h、20m×3）与瞬时时速
        speed_1h = self._compute_smooth_speed(HISTORY_WINDOW, now_ts)
        if speed_1h is not None:
            stats["speed_1h"] = speed_1h

        speed_20mx3 = self._compute_smooth_speed(1200, now_ts)
        if speed_20mx3 is not None:
            stats["speed_20mx3"] = speed_20mx3

        speed_instant = self._compute_instant_speed(now_ts)
        if speed_instant is not None:
            stats["speed_instant"] = speed_instant

        return stats


# ============================================================
# 看榜采样器（手动启动/关闭，活动结束后静默关闭）
# ============================================================
class RankingSampler:
    """按区服手动启停的榜单采样器，为周回跟踪提供实时更新与历史数据"""

    def __init__(self, region: str = DEFAULT_REGION):
        self.region = region
        self.event_id: int | None = None
        self.end_at: float | None = None
        self.latest_data: dict | None = None
        self.latest_rankings: list[dict] = []
        self.latest_ts: float = 0.0
        self.poll_count: int = 0

        self.players: dict[str, PlayerState] = {}
        self._running = False
        self._task: asyncio.Task | None = None
        self._subscribers: dict[str, "ZhouhuiTracker"] = {}

    @property
    def is_running(self) -> bool:
        return self._running

    def add_subscriber(self, key: str, tracker: "ZhouhuiTracker"):
        self._subscribers[key] = tracker

    def remove_subscriber(self, key: str):
        self._subscribers.pop(key, None)

    def _ingest_data(self, data: dict, now_ts: float) -> set[str]:
        """更新所有玩家采样状态，返回本次发生新周回的 userId 集合"""
        self.event_id = data.get("event_id", self.event_id)
        self.end_at = _parse_timestamp_sec(data.get("end_at")) or self.end_at
        rankings = data.get("rankings", [])
        self.latest_data = data
        self.latest_rankings = rankings
        self.latest_ts = now_ts
        self.poll_count += 1

        lap_uids: set[str] = set()
        for entry in rankings:
            uid = entry.get("userId")
            if not uid:
                continue
            rank = entry.get("rank", 0)
            score = entry.get("score", 0)
            name = entry.get("name", "")
            state = self.players.get(uid)
            if state is None:
                self.players[uid] = PlayerState(uid, name, rank, score, now_ts)
            else:
                is_lap, _, _ = state.update(name, rank, score, now_ts)
                if is_lap:
                    lap_uids.add(uid)

        return lap_uids

    async def start(self) -> tuple[bool, str]:
        """校验数据源并启动看榜采样"""
        data = None
        last_err: Exception | None = None
        for attempt in range(3):
            try:
                data = await fetch_latest_ranking(self.region)
                break
            except Exception as e:
                last_err = e
                logger.warning("看榜启动获取排名失败(第%s次): %s", attempt + 1, e)
                if attempt < 2:
                    await asyncio.sleep(1.5)

        if data is None:
            return False, format_fetch_error(last_err)

        now_ts = time.time()
        if is_event_ended(data, now_ts):
            return False, "当前活动已结束，无法开启看榜"

        self._ingest_data(data, now_ts)
        self._running = True
        self._task = asyncio.create_task(self.run())

        top1 = find_entry_by_rank(self.latest_rankings, 1)
        lines = [
            f"📊 已开启看榜（{self.region.upper()}）",
            f"活动 ID：{self.event_id}",
            f"当前采集人数：{len(self.players)}",
        ]
        if top1:
            lines.append(f"当前榜一：{top1.get('name', '')[:12]}（{top1.get('score', 0):,}）")
        lines.append("可随时发送「周回跟踪 [排名]」读取数据并盯周回")
        return True, "\n".join(lines)

    async def stop(self, silent: bool = False):
        """停止看榜采样，同时清理关联的周回跟踪"""
        self._running = False
        task = self._task
        self._task = None
        if task and task is not asyncio.current_task():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

        for key, tracker in list(self._subscribers.items()):
            self._subscribers.pop(key, None)
            _trackers.pop(key, None)
            await tracker.stop()

        if silent:
            logger.info("活动已结束，已静默关闭看榜与关联跟踪: region=%s", self.region)

    def _get_player_speed(self, user_id: str, now_ts: float) -> int | None:
        """从采样历史中计算玩家平滑时速"""
        state = self.players.get(user_id)
        if not state:
            return None
        speed = state._compute_smooth_speed(1200, now_ts)
        if speed is None:
            speed = state._compute_smooth_speed(HISTORY_WINDOW, now_ts)
        if speed is None or speed <= 0:
            return None
        return speed

    def build_neighbor_msgs(
        self, entry: dict, my_speed: int, now_ts: float
    ) -> list[str]:
        """构建邻居排名预测提醒"""
        msgs: list[str] = []
        if my_speed <= 0 or not self.latest_rankings:
            return msgs

        current_rank = entry.get("rank", 0)
        my_score = entry.get("score", 0)

        # 向上查5人
        for delta in range(1, 6):
            n = find_entry_by_rank(self.latest_rankings, current_rank - delta)
            if not n:
                continue
            ns = self._get_player_speed(n.get("userId", ""), now_ts) or 0
            gap = n.get("score", 0) - my_score
            sd = my_speed - ns
            if sd > 0 and gap > 0:
                sec = int(gap / (sd / 3600))
                if 0 < sec < 3 * 3600:
                    h, m = sec // 3600, (sec % 3600) // 60
                    msgs.append(f"预计在{h}:{m:02d}上升一名")
                    break

        # 向下查5人
        for delta in range(1, 6):
            n = find_entry_by_rank(self.latest_rankings, current_rank + delta)
            if not n:
                continue
            ns = self._get_player_speed(n.get("userId", ""), now_ts) or 0
            gap = my_score - n.get("score", 0)
            sd = ns - my_speed
            if sd > 0 and gap > 0:
                sec = int(gap / (sd / 3600))
                if 0 < sec < 3 * 3600:
                    h, m = sec // 3600, (sec % 3600) // 60
                    msgs.append(f"预计在{h}:{m:02d}掉一名")
                    break

        return msgs

    async def run(self):
        """看榜轮询主循环"""
        while self._running:
            await asyncio.sleep(POLL_INTERVAL)
            if not self._running:
                break

            now_ts = time.time()
            # 本地时间先判断是否已过活动结束时间，避免活动结束后仍继续发请求
            if self.end_at is not None and now_ts >= self.end_at:
                _samplers.pop(self.region, None)
                await self.stop(silent=True)
                break

            try:
                data = await fetch_latest_ranking(self.region)
            except Exception as e:
                logger.warning("看榜轮询失败: %s", e)
                continue

            now_ts = time.time()
            if is_event_ended(data, now_ts):
                _samplers.pop(self.region, None)
                await self.stop(silent=True)
                break

            lap_uids = self._ingest_data(data, now_ts)
            if lap_uids and self._subscribers:
                for tracker in list(self._subscribers.values()):
                    if tracker.target_user_id in lap_uids:
                        try:
                            await tracker.on_lap(now_ts)
                        except Exception as e:
                            logger.warning("周回推送回调异常: %s", e)


# ============================================================
# 周回追踪器（连接看榜采样器，先返回当前信息，再持续盯周回）
# ============================================================
class ZhouhuiTracker:
    """连接 RankingSampler，按 userId 读取并持续推送周回"""

    def __init__(
        self,
        key: str,
        rank: int,
        sampler: RankingSampler,
        send: Callable[[str], Awaitable[None]],
    ):
        self.key = key
        self.rank = rank
        self.sampler = sampler
        self.send = send
        self.target_user_id: str = ""
        self.player_name: str = ""
        self._active = False

    def _format_stats_lines(self, state: PlayerState, entry: dict, now_ts: float) -> list[str]:
        """格式化统计字段与邻居预测"""
        lines: list[str] = []
        stats = state.compute_stats(now_ts)

        for key, label in (
            ("avg3", "3周回平均时间"),
            ("avg5", "5周回平均时间"),
            ("avg10", "10周回平均时间"),
        ):
            v = stats.get(key)
            if v is not None:
                lines.append(f"{label}：{format_lap_time(v)}")
        if "laps_1h" in stats:
            lines.append(f"1h周回数：{stats['laps_1h']}")
        if "laps_20mx3" in stats:
            lines.append(f"20m×3周回数：{stats['laps_20mx3']}")
        if "speed_1h" in stats:
            lines.append(f"时速：{stats['speed_1h']:,}")
        if "speed_20mx3" in stats:
            lines.append(f"20m×3时速：{stats['speed_20mx3']:,}")
        if "speed_instant" in stats:
            lines.append(f"瞬时时速：{stats['speed_instant']:,}")

        my_speed = stats.get("speed_1h", 0)
        if my_speed > 0:
            lines.extend(self.sampler.build_neighbor_msgs(entry, my_speed, now_ts))
        return lines

    async def start(self) -> bool:
        """从当前看榜缓存中锁定目标玩家，立即返回当前信息并订阅后续周回"""
        rankings = self.sampler.latest_rankings
        entry = find_entry_by_rank(rankings, self.rank)
        if not entry:
            ranks = [e.get("rank") for e in rankings if isinstance(e.get("rank"), int)]
            avail = f"{min(ranks)}~{max(ranks)}" if ranks else "未知"
            await self.send(
                f"未找到第 {self.rank} 名玩家\n"
                f"（当前数据源提供前 100 名及各分界线名次，可用名次范围：{avail}）"
            )
            return False

        self.target_user_id = entry.get("userId", "")
        self.player_name = entry.get("name", "")[:12]
        if not self.target_user_id:
            await self.send("目标玩家缺少 userId，无法跟踪")
            return False

        now_ts = time.time()
        state = self.sampler.players.get(self.target_user_id)
        if state is None:
            state = PlayerState(
                self.target_user_id,
                self.player_name,
                entry.get("rank", self.rank),
                entry.get("score", 0),
                now_ts,
            )
            self.sampler.players[self.target_user_id] = state

        lines = [
            "✨ 开始跟踪（已连接看榜）",
            f"玩家：{state.name}",
            f"当前排名：t{entry.get('rank', self.rank)}",
            f"当前分Pt：{entry.get('score', 0):,}",
        ]
        if state.last_lap_interval is not None:
            lines.append(
                f"最近周回：{format_lap_time(state.last_lap_interval)}（+{state.last_score_diff:,}）"
            )
        lines.extend(self._format_stats_lines(state, entry, now_ts))
        await self.send("\n".join(lines))

        self._active = True
        self.sampler.add_subscriber(self.key, self)
        return True

    async def on_lap(self, now_ts: float):
        """收到看榜采样器的周回事件，推送格式化战报"""
        if not self._active:
            return
        state = self.sampler.players.get(self.target_user_id)
        entry = find_entry_by_uid(self.sampler.latest_rankings, self.target_user_id)
        if not state or not entry:
            return

        self.player_name = state.name
        lap_interval = state.last_lap_interval or 0.0
        lines = [
            "🔄 发现一次周回",
            f"玩家：{state.name}",
            f"排名：t{entry.get('rank', state.rank)}",
            f"分数：{entry.get('score', state.last_score):,}  (+{state.last_score_diff:,})",
            f"周回时间：{format_lap_time(lap_interval)}",
        ]
        lines.extend(self._format_stats_lines(state, entry, now_ts))
        await self.send("\n".join(lines))

    async def stop(self):
        """停止跟踪"""
        self._active = False
        self.sampler.remove_subscriber(self.key)


# ============================================================
# 全局管理器
# ============================================================
_samplers: dict[str, RankingSampler] = {}
_trackers: dict[str, ZhouhuiTracker] = {}


async def start_watch(region: str = DEFAULT_REGION) -> tuple[bool, str]:
    """手动开启指定区服的看榜采样"""
    existing = _samplers.get(region)
    if existing and existing.is_running:
        return True, (
            f"当前已在看榜中（{region.upper()}，活动 {existing.event_id}，"
            f"已采样 {existing.poll_count} 次）"
        )

    sampler = RankingSampler(region=region)
    ok, msg = await sampler.start()
    if ok:
        _samplers[region] = sampler
    return ok, msg


async def stop_watch(region: str = DEFAULT_REGION) -> bool:
    """手动关闭指定区服的看榜采样（及关联周回跟踪）"""
    sampler = _samplers.pop(region, None)
    if not sampler:
        return False
    await sampler.stop(silent=False)
    return True


def is_watching(region: str = DEFAULT_REGION) -> bool:
    """判断指定区服是否正在看榜"""
    sampler = _samplers.get(region)
    return bool(sampler and sampler.is_running)


async def start_track(
    key: str,
    rank: int,
    region: str,
    send: Callable[[str], Awaitable[None]],
) -> bool:
    """连接正在运行的看榜采样器，先返回当前信息，再持续盯周回"""
    sampler = _samplers.get(region)
    if not sampler or not sampler.is_running:
        await send("当前未开启看榜，请先发送「看榜」启动采样")
        return False

    # 已有追踪则先停止
    await stop_track(key)

    tracker = ZhouhuiTracker(key=key, rank=rank, sampler=sampler, send=send)
    ok = await tracker.start()
    if ok:
        _trackers[key] = tracker
    return ok


async def stop_track(key: str) -> bool:
    """停止指定 key 的周回跟踪"""
    tracker = _trackers.pop(key, None)
    if not tracker:
        return False
    await tracker.stop()
    return True


def is_tracking(key: str) -> bool:
    """判断指定 key 是否正在追踪"""
    return key in _trackers


async def stop_all():
    """插件卸载时清理全部看榜与周回跟踪任务"""
    for key in list(_trackers.keys()):
        await stop_track(key)
    for region in list(_samplers.keys()):
        await stop_watch(region)
