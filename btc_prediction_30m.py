#!/usr/bin/env python3
"""
BTC 30分钟涨跌预测 — 实盘部署 (独立任务)
策略: RSI(14)<30 AND RSI(21)<30 AND BB%(20,2)<-1.0 → 30分钟后涨
与5分钟策略独立运行, 各用各的state/log/PID
"""

import requests, json, time, os, sys, signal, traceback, subprocess
import numpy as np
from datetime import datetime, timezone, timedelta
CST = timezone(timedelta(hours=8))
from collections import defaultdict

# TG bot token: 从 openclaw.json 读取 telegram.botToken (D版 bot，已在群里)
TG_TOKEN = None
CHAT_ID = "6155212881"
TG_GROUP_CHAT_ID = "-1003632648115"

try:
    with open(os.path.expanduser("~/.openclaw/openclaw.json")) as f:
        tg_cfg = json.load(f).get("channels",{}).get("telegram",{})
        TG_TOKEN = tg_cfg.get("botToken", "")
except:
    pass

BOT_TOKEN = TG_TOKEN
STATE_FILE = "/root/liucangyang/btc_prediction_30m_state.json"
LOG_FILE = "/root/liucangyang/btc_prediction_30m.log"
SIGNAL_LEDGER = "/root/liucangyang/signal_ledger_30m.txt"
PID_FILE = "/root/liucangyang/btc_prediction_30m.pid"
POLL_INTERVAL = 2
FAPI_KLINES = "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=1m&limit="

state = {
    'c':[],'o':[],'t':[],'h':[],'l':[],'v':[],
    'ag14':None,'al14':None,
    'ag21':None,'al21':None,
    'prices_20':[],
    'pending':[],
    'wins':0,'losses':0,
    'streak':0,'current_streak_type':None,
    'max_win_streak':0,'max_loss_streak':0,
    'total_signals':0,
    'rsi14_last':None,'rsi21_last':None,'bb_last':None,
    'monthly':defaultdict(lambda:{'w':0,'l':0}),
}

# QQ Bot配置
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


def get_qq_token(force=False):
    """获取QQ Bot1 access token"""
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
        log(f"[QQ1] token刷新失败: HTTP {r.status_code}")
    except Exception as e:
        log(f"[QQ1] token刷新异常: {e}")
    return None

def send_qq(msg):
    """发送QQ私聊"""
    if not QQ_USER_OPENID:
        log("[QQ] 跳过: QQ_USER_OPENID为空")
        return
    token = get_qq_token()
    if not token:
        log("[QQ] 跳过: 无token")
        return
    try:
        url = f"https://api.sgroup.qq.com/v2/users/{QQ_USER_OPENID}/messages"
        payload = {"content": msg, "msg_type": 0}
        headers = {"Authorization": f"QQBot {token}", "Content-Type": "application/json"}
        r = requests.post(url, json=payload, headers=headers, timeout=10)
        if r.status_code == 200:
            log("[QQ] 发送成功")
        else:
            log(f"[QQ] 发送失败 {r.status_code}: {r.text[:80]}")
    except Exception as e:
        log(f"[QQ] 异常: {e}")

def send_wecom_group(msg):
    """推送消息到企业微信群（通过智能机器人SDK WebSocket）"""
    try:
        NODE_PATH = "/root/.nvm/versions/node/v22.22.2/bin/node"
        script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "wecom_group_push.mjs")
        r = subprocess.run([NODE_PATH, script, msg], capture_output=True, timeout=20, text=True)
        if r.returncode == 0:
            log("[企微] 发送成功")
        else:
            log(f"[企微] 发送失败: {r.stderr.strip()}")
    except subprocess.TimeoutExpired:
        log("[企微] 发送超时")
    except Exception as e:
        log(f"[企微] 发送异常: {e}")

def log(m):
    ts=datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    line=f"[{ts}] {m}"; print(line)
    with open(LOG_FILE,'a') as f: f.write(line+'\n')

def siglog(sig_type, entry_time, entry_price, r14, r21, bb, result=None, streak=None, wr=None):
    """信号审计日志: 每笔信号一行"""
    tz=timezone(timedelta(hours=8))
    now=datetime.now(tz).strftime('%Y-%m-%d %H:%M')
    if result is None:
        line=f"{now} 信号 #{state['total_signals']+1} {sig_type} @{entry_time} 入{entry_price:.0f} R14={r14:.1f} R21={r21:.1f} BB={bb:.3f}\n"
    else:
        line=f"{now} 验证 #{state['total_signals']} {result} 入{entry_price:.0f} {sig_type} 胜率{wr:.1f}% {streak}\n"
    with open(SIGNAL_LEDGER,'a') as f: f.write(line)

def tg_send(text):
    try:
        r=requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={'chat_id':CHAT_ID,'text':text}, timeout=10)
        if r.status_code==200:
            return r.json()['result']['message_id']
        else:
            log(f"TG err: {r.status_code} {r.text[:80]}")
            return None
    except Exception as e:
        log(f"TG error: {e}")
        return None

def tg_send_group(text):
    try:
        r=requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={'chat_id':TG_GROUP_CHAT_ID,'text':text}, timeout=10)
        if r.status_code==200:
            return r.json()['result']['message_id']
        else:
            log(f"TG群 err: {r.status_code} {r.text[:80]}")
            return None
    except Exception as e:
        log(f"TG群 error: {e}")
        return None

def save_state():
    s={k:v for k,v in state.items() if k not in ('c','o','h','l','t','v','prices_20')}
    s['monthly']={k:dict(v) for k,v in state['monthly'].items()}
    # pending转为时间戳存储（重启后K线数组重建，idx失效）
    pending_ts=[]
    for p in s.get('pending',[]):
        if 'entry_idx' in p:
            idx=p.pop('entry_idx')
            if idx<len(state['t']):
                p['entry_ts']=state['t'][idx]
        pending_ts.append(p)
    s['pending']=pending_ts
    with open(STATE_FILE,'w') as f: json.dump(s,f)

def init_rsi_bb(prices):
    arr=np.array(prices,dtype=np.float64)
    d=np.diff(arr); g=np.where(d>0,d,0); ls=np.where(d<0,-d,0)
    # RSI14
    ag14=g[:14].mean(); al14=ls[:14].mean()
    for i in range(14,len(arr)):
        ag14=(ag14*13+g[i-1])/14; al14=(al14*13+ls[i-1])/14
    state['ag14']=ag14; state['al14']=al14
    state['rsi14_last']=100 if al14==0 else 100-100/(1+ag14/al14)
    # RSI21
    if len(arr)>=21:
        ag21=g[:21].mean(); al21=ls[:21].mean()
        for i in range(21,len(arr)):
            ag21=(ag21*20+g[i-1])/21; al21=(al21*20+ls[i-1])/21
        state['ag21']=ag21; state['al21']=al21
        state['rsi21_last']=100 if al21==0 else 100-100/(1+ag21/al21)
    else:
        state['ag21']=None; state['al21']=None
        state['rsi21_last']=None
    # BB
    for pr in prices[-20:]:
        state['prices_20'].append(pr)
    if len(state['prices_20'])==20:
        w=np.array(state['prices_20']); sm,st=np.mean(w),np.std(w,ddof=1)
        state['bb_last']=(prices[-1]-sm)/(2*st) if st>1e-9 else 0
    else:
        state['bb_last']=0

def add_bar(t,o,h,l,c,v):
    prev=state['c'][-1] if state['c'] else c
    d=c-prev; gain=max(d,0); loss=max(-d,0)
    # RSI14
    if state['ag14'] is not None:
        state['ag14']=(state['ag14']*13+gain)/14; state['al14']=(state['al14']*13+loss)/14
        a=state['al14']
        state['rsi14_last']=100 if a==0 else 100-100/(1+state['ag14']/a)
    # RSI21
    if state['ag21'] is not None:
        state['ag21']=(state['ag21']*20+gain)/21; state['al21']=(state['al21']*20+loss)/21
        a=state['al21']
        state['rsi21_last']=100 if a==0 else 100-100/(1+state['ag21']/a)
    # BB
    state['prices_20'].append(c)
    if len(state['prices_20'])>20: state['prices_20'].pop(0)
    if len(state['prices_20'])==20:
        w=np.array(state['prices_20']); sm,st=np.mean(w),np.std(w,ddof=1)
        state['bb_last']=(c-sm)/(2*st) if st>1e-9 else 0
    else:
        state['bb_last']=None
    # 追加K线
    state['t'].append(t); state['o'].append(o)
    state['h'].append(h); state['l'].append(l); state['c'].append(c); state['v'].append(v)

def fetch_new_bars():
    try:
        resp=requests.get(FAPI_KLINES+"30",timeout=10); data=resp.json()
        if not isinstance(data,(list,tuple)): return []
    except: return []
    new=[]; last=state['t'][-1] if state['t'] else 0
    for k in data:
        ot=int(k[0])
        if ot<=last: continue
        new.append({'t':ot,'o':float(k[1]),'h':float(k[2]),'l':float(k[3]),'c':float(k[4]),'v':float(k[5])})
        last=ot
    return new

def init_from_binance():
    log("从Binance初始化...")
    try:
        resp=requests.get(FAPI_KLINES+"1000",timeout=15); data=resp.json()
        if not isinstance(data,(list,tuple)): sys.exit(1)
    except: log("初始化失败"); sys.exit(1)
    if len(data)<100: sys.exit(1)
    prices=[]
    for k in data:
        prices.append(float(k[4]))
        state['t'].append(int(k[0])); state['o'].append(float(k[1]))
        state['h'].append(float(k[2])); state['l'].append(float(k[3]))
        state['c'].append(float(k[4])); state['v'].append(float(k[5]))
    init_rsi_bb(prices)
    log(f"初始化: {len(state['c'])}根 R14={state['rsi14_last']:.1f} R21={state['rsi21_last']:.1f} BB={state['bb_last']:.3f}")

def check_signal():
    r14=state['rsi14_last']; r21=state['rsi21_last']; bb=state['bb_last']
    if r14 is None or r21 is None or bb is None: return False
    return (r14<30 and r21<30 and bb<-1.0)

def send_signal(entry_price):
    entry_ts=state['t'][-1]
    entry_dt=datetime.fromtimestamp(entry_ts/1000,tz=CST)
    pred_end=datetime.fromtimestamp((entry_ts+1800000)/1000,tz=CST)
    r14=state['rsi14_last']; r21=state['rsi21_last']; bb=state['bb_last']
    signal_id = f"long_30m_{entry_ts}"
    msg=(f"🟢 30分钟预测\n\n"
         f"📈涨\n"
         f"{'━'*24}\n"
         f"入场: {entry_dt.strftime('%Y-%m-%d %H:%M:%S')} UTC+8\n"
         f"价格: {entry_price:,.2f} USDT\n"
         f"到期: {pred_end.strftime('%Y-%m-%d %H:%M:%S')} UTC+8\n"
         f"预测: 30分钟后上涨\n"
         f"{'━'*24}")
    mid=tg_send(msg)
    tg_send_group(msg)
    send_qq(msg)
    send_wecom_group(msg)
    siglog("上涨", f"{entry_dt.strftime('%H:%M')}-{pred_end.strftime('%H:%M')}", entry_price, r14, r21, bb)
    log(f"信号: 超卖反弹 入价{entry_price:.0f} R14={r14:.1f} R21={r21:.1f} BB={bb:.3f} msg_id={mid}")
    return mid

def send_verify(entry_price,entry_idx,exit_price):
    ok=exit_price>entry_price
    state['total_signals']+=1
    if ok:
        state['wins']+=1
        state['streak']=state['streak']+1 if state['current_streak_type']=='win' else 1
        state['current_streak_type']='win'
        state['max_win_streak']=max(state['max_win_streak'],state['streak'])
    else:
        state['losses']+=1
        state['streak']=state['streak']-1 if state['current_streak_type']=='loss' else -1
        state['current_streak_type']='loss'
        state['max_loss_streak']=max(state['max_loss_streak'],abs(state['streak']))
    ym=datetime.fromtimestamp(state['t'][entry_idx]/1000,tz=timezone.utc).strftime('%Y-%m')
    if ym not in state['monthly']:
        state['monthly'][ym]={'w':0,'l':0}
    state['monthly'][ym][('w' if ok else 'l')]+=1
    wr=state['wins']/(state['wins']+state['losses'])*100 if state['total_signals'] else 0
    e="✅" if ok else "❌"
    streak_str=f"连中{state['streak']}" if state['streak']>0 else f"连挂{abs(state['streak'])}"
    siglog("上涨", f"#{state['total_signals']}", entry_price, 0, 0, 0, "正确" if ok else "错误", streak_str, wr)
    log(f"验证: {'✅' if ok else '❌'} 入{entry_price:.0f}→{exit_price:.0f} "
        f"#{state['total_signals']} wr={wr:.1f}% (不推送验证)")
    return ok

def find_idx_by_ts(ts):
    """在state['t']中查找时间戳ts对应的索引"""
    for i in range(len(state['t'])-1,-1,-1):
        if state['t'][i]==ts:
            return i
    return None

def check_pending():
    now_ts=state['t'][-1] if state['t'] else 0
    still_pending=[]
    for p in state['pending']:
        entry_ts=p.get('entry_ts',0)
        # 如果还没到期，等下一轮
        if now_ts < entry_ts+1800000:
            still_pending.append(p)
            continue
        # 到期了，找entry_idx
        entry_idx=find_idx_by_ts(entry_ts)
        if entry_idx is None:
            log(f"到期验证 找不到entry_ts={entry_ts}，跳过")
            continue
        end_idx=entry_idx+30
        if end_idx>=len(state['c']):
            # 还没到30根，等下一轮
            still_pending.append(p)
            continue
        exit_price=state['c'][end_idx]
        ok=send_verify(p['entry_price'],entry_idx,exit_price)
        log(f"到期验证 ts={entry_ts} idx={entry_idx} 入{p['entry_price']:.0f}→{exit_price:.0f} {'✅' if ok else '❌'}")
    state['pending']=still_pending

def main():
    log("="*50)
    log("BTC 30分钟涨跌预测 v1.0")
    log("策略: R14<30 + R21<30 + BB<-1.0 → 30分钟后涨")
    log("="*50)
    init_from_binance()
    # 从state文件恢复pending（entry_ts → 时间戳匹配）
    try:
        if os.path.exists(STATE_FILE):
            with open(STATE_FILE,'r') as f:
                saved=json.load(f)
            pending_ts=saved.get('pending',[])
            if pending_ts:
                log(f"恢复pending信号: {len(pending_ts)}笔")
                state['pending']=pending_ts
    except Exception as e:
        log(f"恢复pending失败: {e}")
    save_state()
    while True:
        try:
            bars=fetch_new_bars()
            if bars:
                for b in bars:
                    add_bar(b['t'],b['o'],b['h'],b['l'],b['c'],b['v'])
                n=len(state['t'])
                log(f"+{len(bars)}根 共{n} R14={state['rsi14_last']:.1f} "
                    f"R21={state['rsi21_last']:.1f} BB={state['bb_last']:.3f}")
                save_state()
                check_pending()
                if n>=20 and check_signal():
                    now_ts=state['t'][-1]
                    # 同一根1分钟K线只出一轮信号（相邻分钟可以各出一轮）
                    dup=False
                    for p in state['pending']:
                        p_ts=p.get('entry_ts',0)
                        if p_ts>0 and abs(p_ts-now_ts)<60000:
                            dup=True; break
                    if not dup:
                        entry_price=state['c'][-1]
                        send_signal(entry_price)
                        state['pending'].append({
                            'entry_ts':state['t'][-1],'entry_price':entry_price,
                            'rsi14':state['rsi14_last'],'rsi21':state['rsi21_last'],
                            'bb':state['bb_last'],
                        })
                        save_state()
            time.sleep(POLL_INTERVAL)
        except Exception as e:
            log(f"异常: {e}")
            traceback.print_exc()
            time.sleep(POLL_INTERVAL)

def cleanup(*a):
    log("退出...")
    for f in [PID_FILE]:
        try: os.remove(f)
        except: pass
    save_state()
    sys.exit(0)

if __name__=='__main__':
    with open(PID_FILE,'w') as f: f.write(str(os.getpid()))
    signal.signal(signal.SIGTERM,cleanup)
    signal.signal(signal.SIGINT,cleanup)
    main()
