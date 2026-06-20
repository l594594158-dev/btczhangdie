#!/usr/bin/env python3
"""
BTC事件合约实时预测监控 v4.0 — D版策略
做多: RSI14≤18 + BB下轨(EMA20,2.0σ,pop) + 5m跌>0.10% + 1h跌≤2%(非对称)
做空: RSI14≥75 + BB上轨(EMA20,2.0σ,pop) + 5m涨>0.10% + 1h涨≤0.5%(非对称)
持仓: 10分钟 | 盈亏: +4U/-5U | 1h趋势由1m合成整点close
"""

import math, json, time, os, sys, signal
from datetime import datetime, timedelta, timezone
import requests

# ========== 配置 ==========
LOG_FILE = "/root/btc_klines/predict_v4.jsonl"
STATS_FILE = "/root/btc_klines/predict_stats_v4.json"
PENDING_FILE = "/root/btc_klines/pending_v4.json"
NOTIFY_FILE = "/root/btc_klines/notify_queue.jsonl"
SENT_FILE = "/root/btc_klines/sent_ids.json"
BINANCE_KLINES = "https://api.binance.com/api/v3/klines"
BINANCE_TICKER = "https://api.binance.com/api/v3/ticker/price"
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "BTC-Predict/4.0"})

# QQ Bot配置 (bot1 - 主bot, 从Gateway配置读取)
QQ_APP_ID = None
QQ_CLIENT_SECRET = None
QQ_USER_OPENID = None


try:
    with open(os.path.expanduser("~/.openclaw/openclaw.json")) as f:
        oc = json.load(f)
        qq_cfg = oc.get("channels",{}).get("qqbot",{})
        QQ_APP_ID = qq_cfg.get("appId", "")
        QQ_CLIENT_SECRET = qq_cfg.get("clientSecret", "")
    with open(os.path.expanduser("~/.openclaw/qqbot/data/known-users.json")) as f:
        users = json.load(f)
        if users and isinstance(users, list):
            QQ_USER_OPENID = users[0].get("openid", "")
except:
    pass
QQ_TOKEN = None
QQ_TOKEN_EXPIRY = 0

# Telegram Bot配置
TG_TOKEN = None
TG_CHAT_ID = None
TG_GROUP_CHAT_ID = "-1003632648115"
try:
    with open(os.path.expanduser("~/.openclaw/openclaw.json")) as f:
        tg_cfg = json.load(f).get("channels",{}).get("telegram",{})
        TG_TOKEN = tg_cfg.get("botToken", "")
    # chat_id hardcode (from sessions.json)
    TG_CHAT_ID = "6155212881"
except:
    pass



# D版策略参数 (非对称趋势过滤)
RSI_LONG = 18
RSI_SHORT = 75
BB_PERIOD = 20
BB_STD = 2.0
M5_LONG = -0.10         # 5m跌超0.10%
M5_SHORT = 0.10         # 5m涨超0.10%
TREND_LONG = 2.0        # 做多趋势过滤: 1h跌>2%禁
TREND_SHORT = 0.5       # 做空趋势过滤: 1h涨>0.5%禁 (非对称: 涨慢跌快)
EXIT_MINUTES = 10

# ========== 全局状态 ==========
pending_predictions = []
stats = {"total": 0, "wins": 0, "losses": 0, "consecutive_wins": 0, "consecutive_losses": 0, "current_streak": 0}
shutting_down = False

# 去重：已成功推送的信号ID
sent_ids = set()

# 1h合成缓存
_h1_cache = {}  # {整点ts_ms: close}
_h1_chg_cache = {}  # {timestamp: h1chg_pct}

def load_stats():
    global stats
    try:
        with open(STATS_FILE) as f:
            stats = json.load(f)
    except:
        pass

def save_stats():
    with open(STATS_FILE, 'w') as f:
        json.dump(stats, f, indent=2)

def load_sent_ids():
    """加载已成功发送的信号ID"""
    global sent_ids
    try:
        with open(SENT_FILE) as f:
            sent_ids = set(json.load(f))
    except:
        sent_ids = set()

def save_sent_id(msg_id):
    """记录已成功发送的信号ID"""
    global sent_ids
    sent_ids.add(msg_id)
    try:
        with open(SENT_FILE, 'w') as f:
            json.dump(list(sent_ids)[-5000:], f)  # 只保留最近5000条
    except:
        pass

def log_prediction(data):
    with open(LOG_FILE, 'a') as f:
        f.write(json.dumps(data, ensure_ascii=False) + '\n')

def load_pending():
    global pending_predictions
    now = int(time.time())
    try:
        with open(PENDING_FILE) as f:
            pending_predictions = json.load(f)
    except:
        return
    pending_predictions = [p for p in pending_predictions if p['exit_time'] > now]
    save_pending()

def save_pending():
    with open(PENDING_FILE, 'w') as f:
        json.dump(pending_predictions, f)

def get_ticker_price(retries=3, kline_close=None):
    """获取ticker价格，如果提供kline_close作为参考，校验偏差不超过0.5%"""
    for attempt in range(retries):
        try:
            r = SESSION.get(BINANCE_TICKER, params={"symbol": "BTCUSDT"}, timeout=5)
            if r.status_code == 200:
                price = float(r.json()['price'])
                # 价格合理性校验：与K线收盘价偏差≤0.5%
                if kline_close is not None and kline_close > 0:
                    dev = abs(price - kline_close) / kline_close * 100
                    if dev > 0.5:
                        print(f"[TICKER] 价格偏差{dev:.2f}%, 重试(第{attempt+1}次) ticker={price:.2f} kline={kline_close:.2f}")
                        time.sleep(0.5)
                        continue
                return price
        except:
            pass
        time.sleep(0.5)
    # 全部重试失败，降级使用K线收盘价（如有）
    if kline_close is not None:
        print(f"[TICKER] ticker获取失败, 降级使用kline_close={kline_close:.2f}")
        return kline_close
    return None

def fetch_klines(limit=120):
    try:
        r = SESSION.get(BINANCE_KLINES, params={
            "symbol": "BTCUSDT", "interval": "1m", "limit": limit
        }, timeout=10)
        if r.status_code != 200:
            return None
        data = r.json()
        closes = [float(k[4]) for k in data]
        highs = [float(k[2]) for k in data]
        lows = [float(k[3]) for k in data]
        volumes = [float(k[5]) for k in data]
        timestamps = [int(k[0]) for k in data]
        return closes, highs, lows, volumes, timestamps
    except Exception as e:
        print(f"[ERR] fetch_klines: {e}")
        return None

# ========== 指标函数 (Wilder递推版) ==========

def compute_rsi_wilder(closes, period=14):
    """Wilder递推RSI: 只用历史数据, 无前视"""
    n = len(closes)
    if n < period + 1:
        return 50
    diffs = [closes[i] - closes[i-1] for i in range(1, n)]
    m = len(diffs)
    if m < period:
        return 50
    # 初始avg
    avg_gain = sum(max(d, 0) for d in diffs[:period]) / period
    avg_loss = sum(max(-d, 0) for d in diffs[:period]) / period
    # 递推
    for i in range(period, m):
        d = diffs[i]
        avg_gain = (avg_gain * (period - 1) + max(d, 0)) / period
        avg_loss = (avg_loss * (period - 1) + max(-d, 0)) / period
    if avg_loss == 0:
        return 100
    return 100 - 100 / (1 + avg_gain / avg_loss)

def compute_ema(arr, period):
    """EMA: 仅用已有数据"""
    n = len(arr)
    if n < period:
        return sum(arr) / n if n > 0 else 0
    k = 2 / (period + 1)
    ema_val = sum(arr[:period]) / period
    for i in range(period, n):
        ema_val = ema_val + k * (arr[i] - ema_val)
    return ema_val

def compute_bb(closes, period=20, std_mult=2.0):
    """BB: EMA中线 + population std (ddof=0)"""
    n = len(closes)
    if n < period:
        return None, None
    window = closes[-period:]
    midline = compute_ema(closes, period)
    mean = sum(window) / period
    var = sum((x - mean) ** 2 for x in window) / period  # ddof=0
    std = math.sqrt(var)
    return midline + std_mult * std, midline - std_mult * std

def compute_m5(closes):
    """5m真动量: (close[-1]-close[-5])/close[-5]*100"""
    if len(closes) < 6:
        return 0
    return (closes[-1] - closes[-6]) / closes[-6] * 100

def update_h1_cache(timestamps, closes):
    """用1m闭K更新1h合成缓存: 整点(XX:00)的close=该1h最后1m收盘价"""
    global _h1_cache
    for i, ts in enumerate(timestamps):
        # 检查是否是整点 (ms整除3600000)
        if ts % 3600000 == 0:
            _h1_cache[ts] = closes[i]
    # 限制缓存大小
    if len(_h1_cache) > 2000:
        oldest = sorted(_h1_cache.keys())[:500]
        for k in oldest:
            del _h1_cache[k]

def get_h1_trend(timestamps, closes):
    """获取1h趋势: 当前整点close vs 12h前整点close的变化百分比"""
    update_h1_cache(timestamps, closes)
    now_ts = timestamps[-1]
    # 当前整点
    hour_now = (now_ts // 3600000) * 3600000
    close_now = _h1_cache.get(hour_now)
    if close_now is None:
        return None
    # 12h前整点
    hour_12h_ago = hour_now - 12 * 3600000
    close_12h = _h1_cache.get(hour_12h_ago)
    if close_12h is None or close_12h == 0:
        return None
    return (close_now - close_12h) / close_12h * 100

# ========== 策略判断 ==========

def check_long_signal(closes, timestamps):
    """做多: RSI≤18 + BB下轨(2σ) + 5m跌>0.10% + 1h跌≤2%"""
    if len(closes) < 60:
        return None
    
    # 1. RSI Wilder ≤18
    rsi = compute_rsi_wilder(closes)
    if rsi > RSI_LONG:
        return None
    
    # 2. close ≤ BB下轨
    _, bb_lower = compute_bb(closes, BB_PERIOD, BB_STD)
    if bb_lower is None or closes[-1] > bb_lower:
        return None
    
    # 3. 5m动量 < -0.10%
    m5 = compute_m5(closes)
    if m5 > M5_LONG:
        return None
    
    # 4. 1h趋势 ≥ -2% (跌超2%不做多, 非对称宽松)
    h1_trend = get_h1_trend(timestamps, closes)
    if h1_trend is not None and h1_trend < -TREND_LONG:
        return None
    
    return {
        'direction': 'LONG',
        'rsi': round(rsi, 1),
        'bb_lower': round(bb_lower, 2),
        'm5': round(m5, 3),
        'h1_trend': round(h1_trend, 2) if h1_trend is not None else None,
        'current_price': closes[-1]
    }

def check_short_signal(closes, timestamps):
    """做空: RSI≥75 + BB上轨(2σ) + 5m涨>0.10% + 1h涨≤0.5%"""
    if len(closes) < 60:
        return None
    
    # 1. RSI Wilder ≥75
    rsi = compute_rsi_wilder(closes)
    if rsi < RSI_SHORT:
        return None
    
    # 2. close ≥ BB上轨
    bb_upper, _ = compute_bb(closes, BB_PERIOD, BB_STD)
    if bb_upper is None or closes[-1] < bb_upper:
        return None
    
    # 3. 5m动量 > 0.10%
    m5 = compute_m5(closes)
    if m5 < M5_SHORT:
        return None
    
    # 4. 1h趋势 ≤ 0.5% (涨超0.5%不做空, 非对称严格)
    h1_trend = get_h1_trend(timestamps, closes)
    if h1_trend is not None and h1_trend > TREND_SHORT:
        return None
    
    return {
        'direction': 'SHORT',
        'rsi': round(rsi, 1),
        'bb_upper': round(bb_upper, 2),
        'm5': round(m5, 3),
        'h1_trend': round(h1_trend, 2) if h1_trend is not None else None,
        'current_price': closes[-1]
    }

def format_price(p):
    return f"{p:,.2f} USDT"

def format_time(ts):
    return datetime.fromtimestamp(ts + 28800).strftime('%Y-%m-%d %H:%M:%S')

def get_qq_token(force=False):
    """获取QQ Bot1 access token, 可选强制刷新"""
    global QQ_TOKEN, QQ_TOKEN_EXPIRY
    if not force and QQ_TOKEN and time.time() < QQ_TOKEN_EXPIRY - 60:
        return QQ_TOKEN
    if not QQ_APP_ID or not QQ_CLIENT_SECRET:
        return None
    try:
        r = requests.post("https://bots.qq.com/app/getAppAccessToken",
            json={"appId": QQ_APP_ID, "clientSecret": QQ_CLIENT_SECRET}, timeout=10)
        if r.status_code == 200:
            data = r.json()
            QQ_TOKEN = data.get("access_token")
            QQ_TOKEN_EXPIRY = time.time() + int(data.get("expires_in", 7200))
            return QQ_TOKEN
        print(f"[QQ1] token刷新失败: HTTP {r.status_code}")
    except Exception as e:
        print(f"[QQ1] token刷新异常: {e}")
    return None

def send_qq(msg, msg_id=None):
    """推送消息到QQ Bot C2C (无限重试直到成功, 带去重)"""
    if not QQ_USER_OPENID:
        print(f"[QQ] 跳过: QQ_USER_OPENID为空")
        return
    if msg_id and msg_id in sent_ids:
        print(f"[QQ] 已发过{msg_id}, 跳过重发")
        return
    token = get_qq_token(force=True)
    if not token:
        print(f"[QQ] 跳过: 获取token失败")
        return
    retry_delays = [0.3, 0.5, 1, 1, 2, 2, 3, 3, 5, 5, 10]
    for attempt, delay in enumerate(retry_delays):
        try:
            if attempt > 0:
                token = get_qq_token()
            r = requests.post(
                f"https://api.sgroup.qq.com/v2/users/{QQ_USER_OPENID}/messages",
                headers={"Authorization": f"QQBot {token}", "Content-Type": "application/json"},
                json={"content": msg, "msg_type": 0},
                timeout=10)
            if r.status_code == 200:
                if msg_id:
                    save_sent_id(msg_id)
                print(f"[QQ] 发送成功 | {msg_id or 'test'}")
                return
            print(f"[QQ] 第{attempt+1}次: 状态{r.status_code}")
        except Exception as e:
            print(f"[QQ] 第{attempt+1}次: {e}")
        time.sleep(delay)
    try:
        note = {"time": int(time.time()), "msg": f"[QQ待重推] {msg[:150]}", "msg_id": msg_id}
        with open(NOTIFY_FILE, 'a') as f:
            f.write(json.dumps(note, ensure_ascii=False) + "\n")
        os.system("touch /root/btc_klines/.pending_qq")
        print(f"[QQ] 写入待推队列, 主循环将重试")
    except:
        pass

def send_telegram(msg):
    """推送消息到Telegram（私聊）"""
    if not TG_TOKEN or not TG_CHAT_ID:
        print("[TG] 跳过: 配置为空")
        return
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
            json={"chat_id": TG_CHAT_ID, "text": msg},
            timeout=10)
        if r.status_code == 200:
            print(f"[TG] 私聊发送成功")
            return
        print(f"[TG] 私聊发送失败: HTTP {r.status_code}")
    except Exception as e:
        print(f"[TG] 私聊发送异常: {e}")

def send_telegram_group(msg):
    """推送消息到TG交流群"""
    if not TG_TOKEN or not TG_GROUP_CHAT_ID:
        print("[TG群] 跳过: 配置为空")
        return
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
            json={"chat_id": TG_GROUP_CHAT_ID, "text": msg},
            timeout=10)
        if r.status_code == 200:
            print(f"[TG群] 发送成功")
            return
        print(f"[TG群] 发送失败: HTTP {r.status_code}")
    except Exception as e:
        print(f"[TG群] 发送异常: {e}")

def send_wecom(msg):
    note = {"time": int(time.time()), "msg": msg}
    with open("/root/btc_klines/notify_queue.jsonl", "a") as f:
        f.write(json.dumps(note, ensure_ascii=False) + "\n")
    os.system("touch /root/btc_klines/.new_notification")

def send_wecom_group(msg):
    """推送消息到企业微信群（通过智能机器人SDK WebSocket）"""
    import subprocess, shlex
    try:
        # 使用绝对路径调用node（nvm安装，PATH可能不含）
        NODE_PATH = "/root/.nvm/versions/node/v22.22.2/bin/node"
        script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "wecom_group_push.mjs")
        r = subprocess.run([NODE_PATH, script, msg], capture_output=True, text=True, timeout=20)
        if r.returncode == 0:
            print(f"[WECOM群] 发送成功")
        else:
            print(f"[WECOM群] 发送失败: {r.stderr.strip()}")
    except subprocess.TimeoutExpired:
        print(f"[WECOM群] 发送超时")
    except Exception as e:
        print(f"[WECOM群] 发送异常: {e}")

def retry_pending_qq():
    """重试失败的QQ推送（带去重）"""
    flag = "/root/btc_klines/.pending_qq"
    if not os.path.exists(flag):
        return
    try:
        with open(NOTIFY_FILE, 'r') as f:
            lines = f.readlines()
        new_lines = []
        for line in lines:
            item = json.loads(line.strip())
            if item.get("msg","").startswith("[QQ待重推]"):
                msg_id = item.get("msg_id")
                # 去重：如果已成功发过此ID，不再重试
                if msg_id and msg_id in sent_ids:
                    print(f"[QQ重试] {msg_id} 已发过, 跳过")
                    continue
                # 重发
                token = get_qq_token(force=True)
                if not token:
                    print(f"[QQ重试] 获取token失败, 保留待重试")
                    new_lines.append(line)
                    continue
                if token:
                    text = item["msg"].replace("[QQ待重推] ", "") if item["msg"].startswith("[QQ待重推] ") else item["msg"]
                    try:
                        r = requests.post(
                            f"https://api.sgroup.qq.com/v2/users/{QQ_USER_OPENID}/messages",
                            headers={"Authorization": f"QQBot {token}", "Content-Type": "application/json"},
                            json={"content": text, "msg_type": 0}, timeout=10)
                        if r.status_code == 200:
                            if msg_id:
                                save_sent_id(msg_id)
                            print(f"[QQ重试] 发送成功 | {msg_id}")
                            continue  # 成功, 不保留
                        new_lines.append(line)  # 下次再试
                    except:
                        new_lines.append(line)
                else:
                    new_lines.append(line)
            else:
                new_lines.append(line)
        with open(NOTIFY_FILE, 'w') as f:
            f.writelines(new_lines)
        if not any("[QQ待重推]" in l for l in new_lines):
            os.remove(flag)
    except:
        pass

# ========== 主循环 ==========

_last_kline_ts = 0

def main():
    global stats, pending_predictions, shutting_down, _last_kline_ts
    
    load_stats()
    load_sent_ids()
    load_pending()
    bootstrap_from_log()
    
    print(f"[INIT] v4.0 D版策略 (Wilder RSI + EMA BB + pop std + 5bar动量 + 1h趋势过滤)")
    print(f"[INIT] 做多: RSI14≤{RSI_LONG} BB下轨(EMA20,{BB_STD}σ,pop) 5m<{M5_LONG}% 1h≥-{TREND_LONG}%")
    print(f"[INIT] 做空: RSI14≥{RSI_SHORT} BB上轨(EMA20,{BB_STD}σ,pop) 5m>{M5_SHORT}% 1h≤{TREND_SHORT}%")
    print(f"[INIT] 持仓: {EXIT_MINUTES}分钟 | 盈亏+4/-5U")
    print(f"[INIT] 历史统计: {stats['total']}次 {stats['wins']}胜 {stats['losses']}负")
    print(f"[INIT] 待验证: {len(pending_predictions)}笔")
    
    last_kline_check = 0
    
    while not shutting_down:
        now = int(time.time())
        
        # ===== 1. 检查到期预测 =====
        completed = []
        for p in pending_predictions:
            if now >= p['exit_time']:
                completed.append(p)
        
        for p in completed:
            pending_predictions.remove(p)
            
            verify_price = get_ticker_price()
            if verify_price is None:
                pending_predictions.append(p)
                continue
            
            direction = p.get('direction', 'LONG')
            
            if direction == 'LONG':
                is_win = verify_price > p['entry_price']
                change = verify_price - p['entry_price']
            else:
                is_win = verify_price < p['entry_price']
                change = p['entry_price'] - verify_price
            
            change_pct = (change / p['entry_price']) * 100
            
            stats['total'] += 1
            if is_win:
                stats['wins'] += 1
                stats['current_streak'] = stats['current_streak'] + 1 if stats['current_streak'] > 0 else 1
            else:
                stats['losses'] += 1
                stats['current_streak'] = stats['current_streak'] - 1 if stats['current_streak'] < 0 else -1
            
            stats['consecutive_wins'] = max(stats['consecutive_wins'], max(0, stats['current_streak']))
            stats['consecutive_losses'] = max(stats['consecutive_losses'], max(0, -stats['current_streak']))
            
            win_rate = stats['wins'] / stats['total'] * 100 if stats['total'] > 0 else 0
            con_wins = stats['current_streak'] if stats['current_streak'] > 0 else 0
            con_losses = -stats['current_streak'] if stats['current_streak'] < 0 else 0
            
            log_prediction({
                'type': 'verify', 'id': p['id'], 'direction': direction,
                'entry_time': p['entry_time'], 'entry_price': p['entry_price'],
                'verify_time': now, 'verify_price': verify_price,
                'change': round(change, 2), 'change_pct': round(change_pct, 4),
                'is_win': is_win, 'total': stats['total'], 'wins': stats['wins'],
                'losses': stats['losses'], 'win_rate': round(win_rate, 1),
                'con_wins': con_wins, 'con_losses': con_losses, 'reason': p['reason']
            })
            save_stats()
            
            emoji = '✅' if is_win else '❌'
            dir_icon = '📈做多' if direction == 'LONG' else '📉做空'
            
            streak_str = f"连中{con_wins}" if con_wins>0 else f"连挂{con_losses}"
            msg = f"""{emoji} 预测{'正确' if is_win else '错误'}

{'─'*24}
累计总信号#{stats['total']}
胜率{win_rate:.1f}%
{streak_str}
{'─'*24}"""
            print(f"[VERIFY] {p['id']} {direction} -> {'WIN' if is_win else 'LOSS'} | 总{stats['total']} 胜率{win_rate:.1f}%")
            save_pending()
        
        # ===== 2. 重试失败的QQ推送 =====
        if now % 30 == 0:  # 每30秒扫描一次待推队列
            retry_pending_qq()
        
        # ===== 3. 检查新K线 =====
        if now >= last_kline_check + 2:
            last_kline_check = now
            
            result = fetch_klines(1000)
            if result is None:
                time.sleep(0.05)
                continue
            
            closes, highs, lows, volumes, timestamps = result
            
            if timestamps[-1] == _last_kline_ts:
                continue
            _last_kline_ts = timestamps[-1]
            
            # 更新1h缓存
            update_h1_cache(timestamps, closes)
            
            # 启动时1h缓存暖机: 拉24根1hK线填满12h(一次性)
            if not hasattr(main, '_h1_warmed'):
                try:
                    import requests
                    warmup = requests.get(
                        'https://api.binance.com/api/v3/klines',
                        params={'symbol':'BTCUSDT','interval':'1h','limit':24},
                        timeout=10
                    )
                    if warmup.status_code == 200:
                        for k in warmup.json():
                            _h1_cache[int(k[0])] = float(k[4])
                        print(f"[WARMUP] 1h缓存已填充: {len(warmup.json())}根")
                except Exception as e:
                    print(f"[WARMUP] 1h缓存填充失败: {e}")
                main._h1_warmed = True
            
            # 检查做多
            long_signal = check_long_signal(closes, timestamps)
            if long_signal:
                process_signal(long_signal)
            
            # 检查做空
            short_signal = check_short_signal(closes, timestamps)
            if short_signal:
                process_signal(short_signal)
        
        time.sleep(0.05)

def process_signal(signal_data):
    # 先打日志，再发推送（日志优先落地）
    kline_close = signal_data['current_price']
    ticker_price = get_ticker_price(kline_close=kline_close)
    if ticker_price is None:
        return
    
    entry_time = int(time.time())
    exit_time = entry_time + EXIT_MINUTES * 60
    direction = signal_data['direction']
    pred_id = f"{direction.lower()}_{entry_time}"
    
    reason = {
        'direction': direction,
        'rsi': signal_data['rsi'],
        'm5': signal_data['m5'],
        'h1_trend': signal_data.get('h1_trend'),
        'kline_close': kline_close,
        'ticker_price': ticker_price,
    }
    if direction == 'LONG':
        reason['bb_lower'] = signal_data['bb_lower']
    else:
        reason['bb_upper'] = signal_data['bb_upper']
    
    prediction = {
        'id': pred_id,
        'direction': direction,
        'entry_time': entry_time,
        'entry_price': ticker_price,
        'exit_time': exit_time,
        'reason': reason
    }
    pending_predictions.append(prediction)
    save_pending()
    
    # ★ 先落日志，再发推送
    log_prediction({
        'type': 'signal', 'id': pred_id, 'direction': direction,
        'entry_time': entry_time, 'entry_price': ticker_price,
        'exit_time': exit_time, 'reason': reason
    })
    print(f"[SIGNAL] {pred_id} {direction} | RSI={reason['rsi']:.1f} M5={reason['m5']:.3f}% 1h={reason.get('h1_trend', 'N/A')} | 入场{ticker_price:.2f}")
    
    # 通知
    if direction == 'LONG':
        emoji = '🟢'
        dir_icon = '📈涨'
        predict_str = '10分钟后上涨'
        cond_lines = (
            f"RSI14: {reason['rsi']:.1f} (≤{RSI_LONG} ✓)\n"
            f"BB下轨: {format_price(reason['bb_lower'])}\n"
            f"价格: {ticker_price:.2f} (≤下轨 ✓)\n"
            f"5m动量: {reason['m5']:.3f}% (<{M5_LONG}% ✓)\n"
            f"1h趋势: {reason.get('h1_trend', 'N/A'):.2f}% (≥-{TREND_LONG}% ✓)" 
            if reason.get('h1_trend') is not None else
            f"1h趋势: 数据不足(放行)"
        )
        sig_name = "超卖反弹"
    else:
        emoji = '🔴'
        dir_icon = '📉跌'
        predict_str = '10分钟后下跌'
        cond_lines = (
            f"RSI14: {reason['rsi']:.1f} (≥{RSI_SHORT} ✓)\n"
            f"BB上轨: {format_price(reason['bb_upper'])}\n"
            f"价格: {ticker_price:.2f} (≥上轨 ✓)\n"
            f"5m动量: {reason['m5']:.3f}% (>{M5_SHORT}% ✓)\n"
            f"1h趋势: {reason.get('h1_trend', 'N/A'):.2f}% (≤{TREND_SHORT}% ✓)"
            if reason.get('h1_trend') is not None else
            f"1h趋势: 数据不足(放行)"
        )
        sig_name = "超买回调"
    
    msg = f"""{emoji} 10分钟预测

{dir_icon}
━━━━━━━━━━━━━━━━━━
入场: {format_time(entry_time)}
价格: {format_price(ticker_price)}
到期: {format_time(exit_time)}
预测: {predict_str}
━━━━━━━━━━━━━━━━━━
"""
    
    # 记录详细理由到日志（不推送）
    print(f"[SIGNAL] {sig_name} RSI={reason['rsi']:.1f} BB={reason.get('bb_lower',reason.get('bb_upper',0)):.2f} m5={reason['m5']:.3f}% trend={reason.get('h1_trend','N/A')}")
    
    send_wecom(msg)
    send_wecom_group(msg)
    send_qq(msg, pred_id)
    send_telegram(msg)
    send_telegram_group(msg)


def bootstrap_from_log():
    """从JSONL日志自举累计信号数"""
    if stats['total'] > 0:
        return
    import os
    if not os.path.exists(LOG_FILE):
        return
    try:
        total=0; wins=0
        with open(LOG_FILE) as f:
            for line in f:
                line=line.strip()
                if not line: continue
                d=json.loads(line)
                if d.get('type')=='verify':
                    total+=1
                    if d.get('is_win'): wins+=1
        if total>0:
            stats['total']=total
            stats['wins']=wins
            stats['losses']=total-wins
            print(f'[INIT] 台账自举: {total}笔({wins}对) 胜率{wins/total*100:.1f}%')
    except:
        pass


def handle_signal(sig, frame):
    global shutting_down
    print("\n[EXIT] 关闭中...")
    shutting_down = True
    save_stats()
    save_pending()

signal.signal(signal.SIGINT, handle_signal)
signal.signal(signal.SIGTERM, handle_signal)

if __name__ == "__main__":
    main()
