"""
Moesekai 实时排名 WebSocket 服务
================================
端口: 5231 (避开QQ机器人常用端口)
协议: JSON 文本帧

客户端 -> 服务端:
  {"action": "subscribe", "rank": 1, "region": "cn"}
  {"action": "unsubscribe"}
  {"action": "ping"}

服务端 -> 客户端:
  {"type": "subscribed", "rank": 1, "region": "cn", "player_name": "xxx", "score": 123456}
  {"type": "update", "rank": 1, "region": "cn", "player_name": "xxx",
   "score": 123456, "score_diff": 10000, "lap_time_sec": 120,
   "avg3": 125, "avg5": 130, "avg10": 135,
   "laps_1h": 30, "laps_20mx3": 36,
   "speed_1h": 50000, "speed_20mx3": 48000,
   "timestamp": 1234567890.0}
  {"type": "error", "message": "..."}
  {"type": "pong"}
"""

import asyncio
import json
import time
import signal
import sys
from datetime import datetime
from collections import deque

import websockets
from websockets.server import WebSocketServerProtocol

from realtime_ranking import fetch_latest_ranking

# ============================================================
# 配置
# ============================================================
WS_HOST = "0.0.0.0"
WS_PORT = 5231
LAP_MIN_SCORE = 1  # 周回判定阈值
POLL_INTERVAL = 1      # 轮询间隔（秒）

# ============================================================
# 追踪器：每个订阅对应一个追踪任务
# ============================================================

class RankTracker:
    """管理单个排名的追踪状态，向所有订阅的客户端推送更新"""
    
    def __init__(self, rank: int, region: str):
        self.rank = rank
        self.region = region
        self.subscribers: set[WebSocketServerProtocol] = set()
        
        # 追踪状态
        self.last_score = None
        self.last_lap_time = None
        self.last_lap_score = None
        self.player_name = ""
        self.player_user_id = ""
        self.first_lap_done = False
        
        # 滚动窗口
        self.history: deque = deque()  # (timestamp, score)
        self.laps: deque = deque()     # (timestamp, score_increment)

        # 全排名快照：用于计算邻居时速 userId -> (timestamp, score)
        self._prev_rankings: dict = {}
        self._prev_rankings_time: float = 0
        
        self._running = False
        self._task: asyncio.Task | None = None
    
    def add_subscriber(self, ws: WebSocketServerProtocol):
        self.subscribers.add(ws)
    
    def remove_subscriber(self, ws: WebSocketServerProtocol):
        self.subscribers.discard(ws)
    
    @property
    def has_subscribers(self) -> bool:
        return len(self.subscribers) > 0
    
    async def broadcast(self, message: dict):
        """向所有订阅者推送消息"""
        if not self.subscribers:
            return
        data = json.dumps(message, ensure_ascii=False)
        dead = set()
        for ws in self.subscribers:
            try:
                await ws.send(data)
            except websockets.exceptions.ConnectionClosed:
                dead.add(ws)
        self.subscribers -= dead
    
    def compute_stats(self, now_ts: float, current_score: int):
        """计算周回统计数据"""
        stats = {}
        recent_laps = list(self.laps)
        
        # ---- 清理过期数据 ----
        while self.history and self.history[0][0] < now_ts - 3600:
            self.history.popleft()
        while self.laps and self.laps[0][0] < now_ts - 3600:
            self.laps.popleft()
        recent_laps = list(self.laps)
        
        # ---- 多周回平均时间（需要周回） ----
        for n in [3, 5, 10]:
            if len(recent_laps) >= n:
                n_laps = recent_laps[-n:]
                total = n_laps[-1][0] - n_laps[0][0]
                avg = total / (len(n_laps) - 1) if len(n_laps) > 1 else 0
                stats[f"avg{n}"] = round(avg, 1)
            else:
                stats[f"avg{n}"] = None
        
        # ---- 周回计数（有周回就开始记录） ----
        if recent_laps:
            stats["laps_1h"] = len(recent_laps)
            laps_20m = sum(1 for l in recent_laps if l[0] >= now_ts - 1200)
            stats["laps_20mx3"] = laps_20m * 3
        
        # ---- 时速计算（从第一次分数变化就开始） ----
        if len(self.history) >= 2:
            h_first = self.history[0]
            h_last = self.history[-1]
            span = h_last[0] - h_first[0]
            if span > 0:
                stats["speed_1h"] = int((h_last[1] - h_first[1]) / span * 3600)
            
            cutoff = now_ts - 1200
            h_20m = [(t, s) for t, s in self.history if t >= cutoff]
            if len(h_20m) >= 2:
                span_20m = h_20m[-1][0] - h_20m[0][0]
                if span_20m > 0:
                    stats["speed_20mx3"] = int(
                        (h_20m[-1][1] - h_20m[0][1]) / span_20m * 1200
                    )
        
        return stats
    
    def _get_neighbor_speed(self, rankings: list, user_id: str, now_ts: float) -> int | None:
        """计算某个玩家的时速（基于上次快照的分数差）"""
        if not self._prev_rankings or user_id not in self._prev_rankings:
            return None
        prev_entry = self._prev_rankings[user_id]
        entry = next((e for e in rankings if e.get('userId') == user_id), None)
        if not entry:
            return None
        prev_score = prev_entry['score']
        prev_time = prev_entry['time']
        score_gain = entry['score'] - prev_score
        span = now_ts - prev_time
        if span <= 0 or score_gain <= 0:
            return None
        return int(score_gain / span * 3600)

    async def run(self):
        """追踪主循环"""
        self._running = True
        count = 0
        
        while self._running:
            count += 1
            now_ts = time.time()
            
            try:
                data = fetch_latest_ranking(self.region)
                rankings = data.get('rankings', [])
                entry = next(
                    (e for e in rankings if e['rank'] == self.rank),
                    None
                )
                
                if not entry:
                    await asyncio.sleep(POLL_INTERVAL)
                    continue
                
                current_score = entry['score']
                self.player_name = entry.get('name', '')[:12]
                self.player_user_id = entry.get('userId', '')
                
                # 第一次获取
                if self.last_score is None:
                    self.last_score = current_score
                    self.last_lap_time = now_ts
                    self.last_lap_score = current_score
                    self.history.append((now_ts, current_score))
                    self._prev_rankings = {e.get('userId', ''): {'score': e['score'], 'time': now_ts} for e in rankings if e.get('userId')}
                    self._prev_rankings_time = now_ts
                    await self.broadcast({
                        "type": "subscribed",
                        "rank": self.rank,
                        "region": self.region,
                        "player_name": self.player_name,
                        "player_user_id": self.player_user_id,
                        "score": current_score,
                        "timestamp": now_ts,
                    })
                    await asyncio.sleep(POLL_INTERVAL)
                    continue
                
                # 记录历史快照（每5轮，分数有变化才记）
                if count % 5 == 1 and current_score != self.last_score:
                    self.history.append((now_ts, current_score))

                # 检测分数变化
                score_diff = current_score - self.last_score
                
                if score_diff >= LAP_MIN_SCORE:
                    if not self.first_lap_done:
                        # 第一次分数变化：标记开始，重置周回计时起点，但不记周回
                        self.first_lap_done = True
                        self.last_lap_time = now_ts
                        self.last_lap_score = current_score
                        self.history.append((now_ts, current_score))
                    else:
                        # 第二次及以后：记周回
                        lap_interval = now_ts - self.last_lap_time
                        self.laps.append((now_ts, score_diff))
                        
                        stats = self.compute_stats(now_ts, current_score)
                        update_msg = {
                            "type": "update",
                            "rank": self.rank,
                            "region": self.region,
                            "player_name": self.player_name,
                            "player_user_id": self.player_user_id,
                            "score": current_score,
                            "score_diff": score_diff,
                            "lap_time_sec": round(lap_interval, 1),
                            "timestamp": now_ts,
                            **stats,
                        }

                        # ---- 邻居对比 ----
                        my_speed = stats.get("speed_1h", 0)
                        if my_speed > 0 and self._prev_rankings:
                            # 向上查5人
                            for delta in range(1, 6):
                                nr = self.rank - delta
                                n = next((e for e in rankings if e['rank'] == nr), None)
                                if not n:
                                    continue
                                nid = n.get('userId', '')
                                ns = self._get_neighbor_speed(rankings, nid, now_ts)
                                if ns is None:
                                    ns = 0
                                gap = n['score'] - entry['score']
                                sd = my_speed - ns
                                if sd > 0:
                                    sec = int(gap / (sd / 3600))
                                    if 0 < sec < 3 * 3600:
                                        h, m = sec // 3600, (sec % 3600) // 60
                                        update_msg["neighbor_msg_up"] = f"预计在{h}:{m:02d}上升一名"
                                        break

                            # 向下查5人
                            for delta in range(1, 6):
                                nr = self.rank + delta
                                n = next((e for e in rankings if e['rank'] == nr), None)
                                if not n:
                                    continue
                                nid = n.get('userId', '')
                                ns = self._get_neighbor_speed(rankings, nid, now_ts)
                                if ns is None:
                                    ns = 0
                                gap = entry['score'] - n['score']
                                sd = ns - my_speed
                                if sd > 0:
                                    sec = int(gap / (sd / 3600))
                                    if 0 < sec < 3 * 3600:
                                        h, m = sec // 3600, (sec % 3600) // 60
                                        update_msg["neighbor_msg_down"] = f"预计在{h}:{m:02d}掉一名"
                                        break

                        self._prev_rankings = {e.get('userId', ''): {'score': e['score'], 'time': now_ts} for e in rankings if e.get('userId')}
                        self._prev_rankings_time = now_ts
                        await self.broadcast(update_msg)
                        self.last_lap_time = now_ts
                        self.last_lap_score = current_score

                self.last_score = current_score

                # 清理过期数据
                if self.first_lap_done:
                    while self.history and self.history[0][0] < now_ts - 3600:
                        self.history.popleft()
                    while self.laps and self.laps[0][0] < now_ts - 3600:
                        self.laps.popleft()

            except Exception as e:
                await self.broadcast({
                    "type": "error",
                    "message": f"轮询失败: {e}",
                })

            await asyncio.sleep(POLL_INTERVAL)
    
    def stop(self):
        self._running = False


# ============================================================
# WebSocket 管理器
# ============================================================

class TrackerManager:
    """管理所有追踪器实例"""
    
    def __init__(self):
        self.trackers: dict[tuple[int, str], RankTracker] = {}
    
    def get_or_create(self, rank: int, region: str) -> RankTracker:
        key = (rank, region)
        if key not in self.trackers:
            tracker = RankTracker(rank, region)
            self.trackers[key] = tracker
        return self.trackers[key]
    
    def get(self, rank: int, region: str) -> RankTracker | None:
        return self.trackers.get((rank, region))
    
    def remove_if_empty(self, rank: int, region: str):
        key = (rank, region)
        if key in self.trackers and not self.trackers[key].has_subscribers:
            self.trackers[key].stop()
            del self.trackers[key]


manager = TrackerManager()

# 模块级：连接计数 & 停止事件
active_connections = 0
_stop_event = asyncio.Event()


# ============================================================
# 工具函数：供外部检查/停止服务
# ============================================================

def is_idle() -> bool:
    """检查服务是否空闲（没有活跃连接，没有追踪器）"""
    return active_connections == 0 and not manager.trackers

def request_stop():
    """请求停止服务"""
    for key, tracker in list(manager.trackers.items()):
        tracker.stop()
    _stop_event.set()


# ============================================================
# WebSocket 处理
# ============================================================

async def handle_client(ws: WebSocketServerProtocol):
    """处理单个客户端连接"""
    global active_connections
    active_connections += 1

    current_key = None  # (rank, region)
    remote = ws.remote_address
    print(f"[连接] {remote}")
    
    try:
        async for raw in ws:
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                await ws.send(json.dumps({
                    "type": "error",
                    "message": "无效的JSON格式",
                }))
                continue
            
            action = msg.get("action", "")
            
            if action == "ping":
                await ws.send(json.dumps({"type": "pong"}))
                continue
            
            if action == "subscribe":
                rank = msg.get("rank", 1)
                region = msg.get("region", "cn")
                
                # 如果有旧订阅，先取消
                if current_key is not None:
                    old_rank, old_region = current_key
                    old_tracker = manager.get(old_rank, old_region)
                    if old_tracker:
                        old_tracker.remove_subscriber(ws)
                        manager.remove_if_empty(old_rank, old_region)
                
                # 加入新订阅
                tracker = manager.get_or_create(rank, region)
                tracker.add_subscriber(ws)
                current_key = (rank, region)
                
                # 如果追踪器还没运行，启动
                if not tracker._running:
                    tracker._task = asyncio.create_task(tracker.run())
                
                # 立即发送当前状态（如果有）
                if tracker.last_score is not None:
                    await ws.send(json.dumps({
                        "type": "subscribed",
                        "rank": rank,
                        "region": region,
                        "player_name": tracker.player_name,
                        "player_user_id": tracker.player_user_id,
                        "score": tracker.last_score,
                        "timestamp": time.time(),
                    }))
                else:
                    await ws.send(json.dumps({
                        "type": "subscribed",
                        "rank": rank,
                        "region": region,
                        "message": "正在获取初始数据...",
                    }))
                
                print(f"[订阅] {remote} -> #{rank} @ {region}")
            
            elif action == "unsubscribe":
                if current_key is not None:
                    old_rank, old_region = current_key
                    old_tracker = manager.get(old_rank, old_region)
                    if old_tracker:
                        old_tracker.remove_subscriber(ws)
                        manager.remove_if_empty(old_rank, old_region)
                    current_key = None
                    await ws.send(json.dumps({
                        "type": "unsubscribed",
                        "message": "已取消订阅",
                    }))
                    print(f"[取消] {remote}")
                else:
                    await ws.send(json.dumps({
                        "type": "error",
                        "message": "当前没有订阅",
                    }))
            
            else:
                await ws.send(json.dumps({
                    "type": "error",
                    "message": f"未知操作: {action}",
                }))
    
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        # 清理
        if current_key is not None:
            old_rank, old_region = current_key
            old_tracker = manager.get(old_rank, old_region)
            if old_tracker:
                old_tracker.remove_subscriber(ws)
                manager.remove_if_empty(old_rank, old_region)
        
        active_connections -= 1
        print(f"[断开] {remote} (剩余连接: {active_connections})")
        
        # 没有活跃连接了，自动停止服务
        if is_idle():
            print("[空闲] 无活跃连接，服务即将停止")
            request_stop()


# ============================================================
# 启动
# ============================================================

async def main():
    global _stop_event
    _stop_event.clear()

    print("=" * 60)
    print(f"  Moesekai 实时排名 WebSocket 服务")
    print(f"  监听: {WS_HOST}:{WS_PORT}")
    print(f"  端口说明: {WS_PORT} 避开QQ机器人常用端口")
    print("=" * 60)
    print()
    print("客户端连接后发送JSON:")
    print('  {"action": "subscribe", "rank": 1, "region": "cn"}')
    print('  {"action": "unsubscribe"}')
    print()
    
    # 信号处理（Windows兼容）
    def _signal_handler():
        print("\n正在关闭服务...")
        request_stop()
    
    # 注册信号
    try:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _signal_handler)
            except NotImplementedError:
                pass
    except Exception:
        pass
    
    async with websockets.serve(
        handle_client,
        WS_HOST,
        WS_PORT,
        ping_interval=30,
        ping_timeout=10,
    ):
        print(f"服务已启动！ws://{WS_HOST}:{WS_PORT}")
        try:
            await _stop_event.wait()
        except (KeyboardInterrupt, asyncio.CancelledError):
            pass
    
    print("服务已关闭")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n服务已停止")