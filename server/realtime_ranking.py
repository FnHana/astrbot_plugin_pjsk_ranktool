"""
Moesekai 实时排行榜数据获取示例
================================
数据来源: https://rks.exmeaning.com/api/public/{region}/latest
支持区服: cn (国服), jp (日服), tw (繁中), kr (韩服), en (国际服)
"""

import json
import time
import urllib.request
import urllib.error
from datetime import datetime
from collections import deque


def fetch_latest_ranking(region: str = "cn") -> dict:
    """获取指定区服的最新实时排名数据"""
    url = f"https://rks.exmeaning.com/api/public/{region}/latest/"
    req = urllib.request.Request(url)
    req.add_header("User-Agent", "Mozilla/5.0")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        print(f"HTTP 错误: {e.code}")
        raise
    except urllib.error.URLError as e:
        print(f"网络错误: {e.reason}")
        raise


def pretty_print_ranking(data: dict, top_n: int = 10):
    """美观地打印排名数据的前 N 名"""
    print("=" * 60)
    print(f"活动 ID: {data['event_id']}")
    print(f"区服:     {data['region']}")
    print(f"更新时间: {datetime.fromtimestamp(data['updated_at'] / 1000)}")
    print(f"排名人数: {len(data['rankings'])}")
    print("=" * 60)
    print(f"{'排名':<6} {'分数':<12} {'玩家名':<20} {'用户ID':<22}")
    print("-" * 60)
    for entry in data['rankings'][:top_n]:
        rank = entry['rank']
        score = entry['score']
        name = entry.get('name', '')[:18]
        user_id = entry.get('userId', '')
        print(f"{rank:<6} {score:<12,} {name:<20} {user_id:<22}")
    total = len(data['rankings'])
    if total > top_n:
        print(f"... 还有 {total - top_n} 条排名数据")


def poll_ranking(region: str = "cn", interval: int = 10, max_count: int = 0):
    """每隔 interval 秒轮询一次排名数据"""
    count = 0
    prev_data = None
    print(f"开始轮询 {region} 服实时排名，每 {interval} 秒一次")
    print("按 Ctrl+C 停止\n")
    try:
        while max_count == 0 or count < max_count:
            count += 1
            now = datetime.now().strftime("%H:%M:%S")
            try:
                data = fetch_latest_ranking(region)
                rankings = data['rankings']
                updated = datetime.fromtimestamp(data['updated_at'] / 1000)
                if prev_data:
                    prev_map = {e['userId']: e for e in prev_data['rankings']}
                    changes = []
                    for entry in rankings:
                        uid = entry.get('userId')
                        prev = prev_map.get(uid)
                        if prev:
                            rank_diff = prev['rank'] - entry['rank']
                            score_diff = entry['score'] - prev['score']
                            if rank_diff != 0 or score_diff != 0:
                                changes.append({
                                    'name': entry.get('name', uid),
                                    'rank': entry['rank'],
                                    'rank_change': rank_diff,
                                    'score_change': score_diff,
                                })
                    top3 = rankings[:3]
                    print(f"[{now}] 更新于 {updated} | TOP3: "
                          f"{top3[0]['name']}({top3[0]['score']:,}) / "
                          f"{top3[1]['name']}({top3[1]['score']:,}) / "
                          f"{top3[2]['name']}({top3[2]['score']:,}) | "
                          f"变化: {len(changes)} 人")
                    for ch in changes[:5]:
                        arrow = "↑" if ch['rank_change'] > 0 else "↓"
                        print(f"    {ch['name']}: 排名{arrow}{abs(ch['rank_change'])} "
                              f"(分数+{ch['score_change']:,})")
                else:
                    print(f"[{now}] 更新于 {updated} | 共 {len(rankings)} 条排名")
                prev_data = data
            except Exception as e:
                print(f"[{now}] 获取失败: {e}")
            time.sleep(interval)
    except KeyboardInterrupt:
        print(f"\n轮询结束，共获取 {count} 次")


def track_player(region: str, target_user_id: str, interval: int = 10, times: int = 30):
    """追踪指定玩家的排名变化"""
    print(f"追踪玩家 {target_user_id} 在 {region} 服的排名变化\n")
    for i in range(times):
        try:
            data = fetch_latest_ranking(region)
            now = datetime.now().strftime("%H:%M:%S")
            player = None
            for entry in data['rankings']:
                if entry.get('userId') == target_user_id:
                    player = entry
                    break
            if player:
                sig = player.get('word', player.get('signature', ''))[:30]
                print(f"[{now}] 排名 #{player['rank']} | "
                      f"分数 {player['score']:,} | "
                      f"玩家 {player.get('name', '')} | "
                      f"签名: {sig}")
            else:
                print(f"[{now}] 玩家不在前 {len(data['rankings'])} 名内")
        except Exception as e:
            print(f"[{now}] 错误: {e}")
        time.sleep(interval)


def fetch_event_prediction(event_id: int, region: str = "cn") -> dict:
    """获取活动的预测数据"""
    url = f"https://rk.exmeaning.com/public/event/{event_id}/latest?region={region}"
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_event_kline(event_id: int, region: str = "cn") -> dict:
    """获取活动的 K 线图数据"""
    url = f"https://rk.exmeaning.com/public/event/{event_id}/kline?region={region}"
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


# ============================================================
# 追踪指定名次 + 周回分析
# ============================================================

def format_time(seconds: float) -> str:
    """将秒数格式化为 mm:ss"""
    m = int(seconds // 60)
    s = int(seconds % 60)
    return f"{m}:{s:02d}"


def track_rank(rank: int, region: str):
    """
    追踪指定名次，统计周回信息
    
    周回判定: 分数比上一次记录增加 >= 1 万时计为一次有效周回
    （排除因数据刷新波动导致的微小变化）
    显示的周回时间 = 距离上一次周回判定的时间差
    """
    LAP_MIN_SCORE = 10000  # 最小周回分数增幅阈值
    
    # 滚动窗口: 存储 (timestamp, score) 快照
    # 用于统计近20分钟/1小时数据
    history = deque()  # 元素: (unix_time, score)
    
    # 周回记录: 每次分数跳变记录一次
    # 元素: (timestamp, lap_score_increment)
    laps = deque()
    
    last_score = None       # 上一次记录的分数
    last_lap_time = None    # 上一次周回的时间
    last_lap_score = None   # 上一次周回时的分数
    first_lap_done = False  # 是否已发生过第一次周回（之后才开始记录统计数据）
    
    count = 0
    
    print(f"\n>> 追踪 {region} 服第 {rank} 名 (每1秒轮询, Ctrl+C停止)")
    print(f">> 周回阈值: 单次增幅 ≥ {LAP_MIN_SCORE:,}")
    print("=" * 85)
    
    try:
        while True:
            count += 1
            data = fetch_latest_ranking(region)
            now_ts = time.time()
            now_str = datetime.now().strftime("%H:%M:%S")
            
            # 查找目标名次的玩家
            entry = next((e for e in data['rankings'] if e['rank'] == rank), None)
            if not entry:
                time.sleep(1)
                continue
            
            current_score = entry['score']
            player_name = entry.get('name', '')[:12]
            
            # 从第一次周回之后才开始记录历史快照（每5秒记录一次）
            if first_lap_done and count % 5 == 1:
                history.append((now_ts, current_score))
            
            # ---- 首次获取，初始化 ----
            if last_score is None:
                last_score = current_score
                last_lap_time = now_ts
                last_lap_score = current_score
                print(f"[{now_str}] #{rank} {player_name:<12}  "
                      f"分数: {current_score:>12,}  (开始追踪)")
                time.sleep(1)
                continue
            
            # ---- 检测分数变化 ----
            score_diff = current_score - last_score
            if score_diff >= LAP_MIN_SCORE:
                # 这是一次有效周回
                lap_interval = now_ts - last_lap_time
                laps.append((now_ts, score_diff))
                
                # 第一次周回时标记，并开始记录历史
                if not first_lap_done:
                    first_lap_done = True
                    # 第一次周回时，用当前时间和分数初始化历史
                    history.append((now_ts, current_score))
                
                # 构建输出行
                parts = []
                parts.append(f"[{now_str}]")
                parts.append(f"#{rank} {player_name:<12}")
                parts.append(f"{current_score:>12,}")
                parts.append(f"(+{score_diff:,})")
                
                # 1. 本次周回时间
                parts.append(f"⏱{format_time(lap_interval)}")
                
                # ---- 计算多周回平均时间 ----
                recent_laps = list(laps)
                
                if len(recent_laps) >= 2:
                    for n in [3, 5, 10]:
                        if len(recent_laps) >= n:
                            n_laps = recent_laps[-n:]
                            total_time = n_laps[-1][0] - n_laps[0][0]
                            avg_time = total_time / (len(n_laps) - 1) if len(n_laps) > 1 else 0
                            parts.append(f"avg{n}={format_time(avg_time)}")
                        else:
                            parts.append(f"avg{n}=--:--")
                
                # ---- 滑动窗口统计（仅在第2次周回及以后有效）----
                if len(recent_laps) >= 2:
                    now = now_ts
                    
                    # 清理旧数据：移除超过1小时的历史
                    while history and history[0][0] < now - 3600:
                        history.popleft()
                    # 清理旧周回
                    while laps and laps[0][0] < now - 3600:
                        laps.popleft()
                    
                    recent_laps = list(laps)
                    
                    # 1h周回 (近1小时周回数)
                    laps_1h = len(recent_laps)
                    parts.append(f"1h周回={laps_1h}")
                    
                    # 20m×3周回 (近20分钟周回数 * 3)
                    laps_20m = sum(1 for l in recent_laps if l[0] >= now - 1200)
                    parts.append(f"20m×3周回={laps_20m * 3}")
                    
                    # 时速 (近1小时分数变化量)
                    if len(history) >= 2:
                        h_first = history[0]
                        h_last = history[-1]
                        time_span = h_last[0] - h_first[0]
                        if time_span > 0:
                            speed_per_hour = int((h_last[1] - h_first[1]) / time_span * 3600)
                            parts.append(f"时速={speed_per_hour:,}")
                        
                        # 20m×3时速 (近20分钟分数变化 * 3)
                        cutoff_20m = now - 1200
                        h_20m = [(t, s) for t, s in history if t >= cutoff_20m]
                        if len(h_20m) >= 2:
                            span_20m = h_20m[-1][0] - h_20m[0][0]
                            if span_20m > 0:
                                speed_20m = int((h_20m[-1][1] - h_20m[0][1]) / span_20m * 1200)
                                parts.append(f"20m×3时速={speed_20m:,}")
                
                print("  ".join(parts))
                
                last_lap_time = now_ts
                last_lap_score = current_score
            
            last_score = current_score
            
            # 清理过期历史数据（仅在开始记录后执行）
            if first_lap_done:
                while history and history[0][0] < now_ts - 3600:
                    history.popleft()
                while laps and laps[0][0] < now_ts - 3600:
                    laps.popleft()
            
            time.sleep(1)
            
    except KeyboardInterrupt:
        print(f"\n共刷新 {count} 次")
        if laps:
            total_laps = len(laps)
            print(f"总计周回: {total_laps} 次")
            if total_laps >= 2:
                total_time = laps[-1][0] - laps[0][0]
                avg = total_time / (total_laps - 1) if total_laps > 1 else 0
                print(f"平均周回时间: {format_time(avg)}")
                # 最近10次平均
                n = min(10, len(laps))
                if n >= 2:
                    sum_intervals = sum(laps[-i][0] - laps[-i-1][0] for i in range(1, n))
                    avg10 = sum_intervals / (n - 1)
                    print(f"最近{n}次平均: {format_time(avg10)}")
                else:
                    print("最近10次平均: N/A")


# ============================================================
# 使用示例
# ============================================================

if __name__ == "__main__":
    import sys
    
    print("Moesekai 实时排名追踪工具")
    print("=" * 85)
    
    if len(sys.argv) >= 2:
        arg = sys.argv[1]
        if arg == "track":
            rank = int(sys.argv[2]) if len(sys.argv) > 2 else 1
            region = sys.argv[3] if len(sys.argv) > 3 else "cn"
            track_rank(rank, region)
        elif arg == "poll":
            interval = int(sys.argv[2]) if len(sys.argv) > 2 else 5
            region = sys.argv[3] if len(sys.argv) > 3 else "cn"
            print("\n>> 示例: 一次性获取国服 TOP10")
            data = fetch_latest_ranking("cn")
            pretty_print_ranking(data, top_n=10)
            poll_ranking(region, interval)
        else:
            print("用法:")
            print("  python realtime_ranking.py track <名次>  - 追踪指定名次(含周回分析)")
            print("  python realtime_ranking.py track <名次> jp - 追踪日服指定名次")
            print("  python realtime_ranking.py poll <秒数>   - 轮询监测排名变化")
    else:
        # ---- 默认: 显示示例 ----
        print("\n>> 示例1: 获取国服 TOP10")
        data = fetch_latest_ranking("cn")
        pretty_print_ranking(data, top_n=10)
        
        print("\n>> 示例2: 各服 TOP1 分数对比")
        for r in ["cn", "jp", "tw", "kr", "en"]:
            try:
                d = fetch_latest_ranking(r)
                t1 = d['rankings'][0]
                print(f"  [{r.upper():>3}]  第1名: {t1['score']:>12,}  |  {t1.get('name','')}")
            except Exception as e:
                print(f"  [{r.upper():>3}]  获取失败: {e}")
        
        print("\n用法提示:")
        print("  python realtime_ranking.py track <名次>  - 追踪指定名次(含周回分析)")