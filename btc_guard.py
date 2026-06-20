#!/usr/bin/env python3
"""
BTC预测双任务自检守护 (每分钟执行)
- 检查5m和30m预测进程是否存活, 熄火自动拉起来
- 检查状态文件, 确认信号推送正常
"""
import os,sys,requests,json,time
from datetime import datetime,timezone,timedelta

BOT_TOKEN="8911387683:AAFAxDeXcRqZLnIht2bHZi3gEapmz_Vilhg"
CHAT_ID="6155212881"
WORKDIR="/root/liucangyang"
TASKS=[
    {'name':'5min涨跌预测','script':'btc_prediction.py','pidfile':'btc_prediction.pid','log':'btc_prediction.log'},
    {'name':'30min涨跌预测','script':'btc_prediction_30m.py','pidfile':'btc_prediction_30m.pid','log':'btc_prediction_30m.log'},
]
GUARD_LOG="/root/liucangyang/btc_guard.log"
STATE_FILE_5M="/root/liucangyang/btc_prediction_state.json"
STATE_FILE_30M="/root/liucangyang/btc_prediction_30m_state.json"

def log(m):
    ts=datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    line=f"[{ts}] {m}"; print(line)
    with open(GUARD_LOG,'a') as f: f.write(line+'\n')

def tg_send(text):
    try:
        r=requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={'chat_id':CHAT_ID,'text':text}, timeout=10)
        if r.status_code==200: return r.json()['result']['message_id']
    except: pass
    return None

def process_alive(pid):
    """检查PID是否存活"""
    if not pid: return False
    try:
        os.kill(pid,0); return True
    except: return False

def read_pid(path):
    try:
        with open(path) as f: return int(f.read().strip())
    except: return None

def restart_task(task):
    """拉起来"""
    log(f"⚠️ {task['name']} 熄火! 正在重启...")
    cmd=f"cd {WORKDIR} && nohup python3 {task['script']} >> {task['log']} 2>&1 &"
    os.system(cmd)
    time.sleep(3)
    pid=read_pid(f"{WORKDIR}/{task['pidfile']}")
    if pid and process_alive(pid):
        log(f"✅ {task['name']} 重启成功 PID={pid}")
        tg_send(f"🔄 {task['name']} 熄火已自动重启 PID={pid}")
        return True
    else:
        log(f"❌ {task['name']} 重启失败!")
        tg_send(f"🚨 {task['name']} 熄火且重启失败!")
        return False

def check_stuck(state_file, task_name):
    """检查状态文件是否有异常"""
    try:
        with open(state_file) as f:
            s=json.load(f)
        total=s.get('total_signals',0)
        last_receipt=s.get('_last_receipt',None)
        # 读取最新日志尾部
        logfile=f"{WORKDIR}/{TASKS[0]['log'] if '5min' in task_name else TASKS[1]['log']}"
        try:
            with open(logfile,'rb') as f:
                # 取最后3行
                f.seek(0,2); size=f.tell()
                if size>1000:f.seek(-1000,2)
                else:f.seek(0)
                last_lines=f.read().decode(errors='replace').splitlines()[-3:]
        except: last_lines=[]
        
        return {
            'total':total,
            'last_receipt':last_receipt,
            'last_log_lines':'\n'.join(last_lines)
        }
    except:
        return {'total':0,'last_receipt':None,'last_log_lines':'无法读取'}

def main():
    log("="*40)
    log("双任务自检开始")
    log("="*40)
    
    all_ok=True
    
    for task in TASKS:
        pid=read_pid(f"{WORKDIR}/{task['pidfile']}")
        alive=process_alive(pid)
        
        if alive:
            log(f"✅ {task['name']} 正常运行 PID={pid}")
        else:
            all_ok=False
            # 进程已死, 重启
            restart_task(task)
    
    # 如果两个都正常, 检查最近日志是否有异常
    if all_ok:
        # 检查5m日志最后几行
        for task in TASKS:
            logfile=f"{WORKDIR}/{task['log']}"
            try:
                with open(logfile,'rb') as f:
                    f.seek(0,2); size=f.tell()
                    if size>500: f.seek(-500,2)
                    else: f.seek(0)
                    last=f.read().decode(errors='replace').splitlines()[-2:]
                lines='; '.join(last[-2:]).strip()
                log(f"{task['name']}: {lines}")
            except:
                log(f"{task['name']}: 日志不可读")
    
    log("自检完成")

if __name__=='__main__':
    main()
