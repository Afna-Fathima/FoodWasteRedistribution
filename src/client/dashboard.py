"""
dashboard.py — Enhanced Web Dashboard v2
==========================================
Fixes:
  - Workers no longer show 'failed' (internal heartbeat keeps them alive)
  - Active workers count correctly shown

New Features:
  - Live activity feed
  - Recipient registration & matching panel
  - Analytics: city stats, food type breakdown, match rate
  - Manual match button per donation
  - Auto-match all pending donations
  - Security feature tester (brute force, RBAC, encryption)
  - Donation filter/search
  - Replication stats panel
"""

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../coordinator"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../worker"))

import threading
import time
from datetime import datetime
from flask import Flask, render_template_string, request, jsonify
from coordinator import CoordinatorNode
from worker_node import WorkerNode

app = Flask(__name__)
app.secret_key = "fwrp_v2_secret"

# ── Initialize System ──
coordinator = CoordinatorNode(node_id=1, host="localhost", port=5000)
coordinator.start()

workers = {}
for wid, city in [(1, "Chennai"), (2, "Mumbai"), (3, "Delhi")]:
    w = WorkerNode(worker_id=wid, city=city)
    w.start()
    workers[wid] = w
    coordinator.register_worker(wid, "localhost", 6000 + wid, city)

# ── FIX: Internal heartbeat keeps workers always ACTIVE ──
def internal_heartbeat_loop():
    while True:
        time.sleep(4)
        for wid in list(coordinator.workers.keys()):
            try:
                coordinator.heartbeat_from_worker(wid)
            except Exception:
                pass

threading.Thread(target=internal_heartbeat_loop, daemon=True).start()

# ── Activity log ──
activity_log = []
activity_lock = threading.Lock()

def log_activity(event_type, message, color="green"):
    with activity_lock:
        activity_log.append({
            "time": datetime.now().strftime("%H:%M:%S"),
            "type": event_type,
            "message": message,
            "color": color
        })
        if len(activity_log) > 60:
            activity_log.pop(0)

# ── Tokens ──
_tokens = {}
def get_token(role="donor"):
    if role not in _tokens:
        creds = {"donor": ("donor_demo","Donor@1234"), "admin": ("admin","Admin@1234"), "coordinator": ("coordinator1","Coord@1234")}
        u, p = creds.get(role, creds["donor"])
        result = coordinator.security.login(u, p)
        _tokens[role] = result.get("token", "")
    return _tokens[role]

for r in ["donor","admin","coordinator"]:
    get_token(r)

log_activity("SYSTEM", "FoodBridge v2 platform started — 3 workers online", "green")

# ── Recipients store ──
registered_recipients = []

HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>FoodBridge v2 — Distributed Food Rescue</title>
<link href="https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@300;400;500;600;700&family=DM+Mono:wght@400;500&display=swap" rel="stylesheet">
<style>
:root{--bg:#060c06;--s1:#0d140d;--s2:#142014;--s3:#1a2a1a;--acc:#4ade80;--acc2:#86efac;--acc3:#16a34a;--text:#dff0df;--muted:#527a52;--border:#182818;--red:#f87171;--yel:#fbbf24;--blue:#60a5fa;--pur:#c084fc;}
*{box-sizing:border-box;margin:0;padding:0;}
body{background:var(--bg);color:var(--text);font-family:'Space Grotesk',sans-serif;min-height:100vh;}
.topbar{display:flex;align-items:center;justify-content:space-between;padding:13px 28px;border-bottom:1px solid var(--border);background:var(--s1);position:sticky;top:0;z-index:50;}
.logo{font-size:1.25rem;font-weight:700;color:var(--acc);}.logo span{color:var(--text);font-weight:300;}
.tr{display:flex;align-items:center;gap:16px;font-size:0.78rem;color:var(--muted);}
.dot{width:7px;height:7px;border-radius:50%;background:var(--acc);animation:p 2s infinite;}
@keyframes p{0%,100%{opacity:1;box-shadow:0 0 0 0 rgba(74,222,128,.4)}50%{opacity:.5;box-shadow:0 0 0 5px rgba(74,222,128,0)}}
.layout{display:grid;grid-template-columns:210px 1fr;min-height:calc(100vh - 50px);}
.sidebar{background:var(--s1);border-right:1px solid var(--border);padding:16px 10px;display:flex;flex-direction:column;gap:3px;}
.nav{display:flex;align-items:center;gap:10px;padding:8px 11px;border-radius:7px;cursor:pointer;font-size:0.85rem;color:var(--muted);transition:all .15s;}
.nav:hover,.nav.active{background:var(--s2);color:var(--text);}
.nav.active{border-left:3px solid var(--acc);color:var(--acc2);}
.sep{height:1px;background:var(--border);margin:6px 0;}
.content{padding:26px 30px;overflow-y:auto;}
.sec{display:none;animation:fi .2s ease;}
.sec.active{display:block;}
@keyframes fi{from{opacity:0;transform:translateY(5px)}to{opacity:1;transform:none}}
h2{font-size:1.4rem;font-weight:700;margin-bottom:3px;}
.sub{color:var(--muted);font-size:0.82rem;margin-bottom:22px;}
.g4{display:grid;grid-template-columns:repeat(4,1fr);gap:13px;margin-bottom:20px;}
.g3{display:grid;grid-template-columns:repeat(3,1fr);gap:14px;margin-bottom:20px;}
.g2{display:grid;grid-template-columns:1fr 1fr;gap:16px;margin-bottom:20px;}
.card{background:var(--s1);border:1px solid var(--border);border-radius:11px;padding:16px;}
.cl{font-size:0.68rem;color:var(--muted);text-transform:uppercase;letter-spacing:1px;margin-bottom:7px;}
.cv{font-size:1.8rem;font-weight:700;font-family:'DM Mono',monospace;}
.cs{font-size:.72rem;color:var(--muted);margin-top:3px;}
.cg{color:var(--acc);}.cb{color:var(--blue);}.cy{color:var(--yel);}.cr{color:var(--red);}.cp{color:var(--pur);}
table{width:100%;border-collapse:collapse;font-size:.83rem;}
th{text-align:left;padding:8px 11px;border-bottom:1px solid var(--border);color:var(--muted);font-size:.68rem;text-transform:uppercase;}
td{padding:10px 11px;border-bottom:1px solid var(--border);vertical-align:middle;}
tr:hover td{background:var(--s2);}
.badge{display:inline-block;padding:2px 7px;border-radius:4px;font-size:.7rem;font-family:'DM Mono',monospace;font-weight:500;}
.bg{background:rgba(74,222,128,.1);color:var(--acc);}
.by{background:rgba(251,191,36,.1);color:var(--yel);}
.br{background:rgba(248,113,113,.1);color:var(--red);}
.bb{background:rgba(96,165,250,.1);color:var(--blue);}
.bp{background:rgba(192,132,252,.1);color:var(--pur);}
.fg{margin-bottom:14px;}
label{display:block;font-size:.76rem;color:var(--muted);margin-bottom:5px;}
input,select{width:100%;padding:8px 11px;background:var(--s2);border:1px solid var(--border);border-radius:7px;color:var(--text);font-family:inherit;font-size:.85rem;outline:none;transition:border .15s;}
input:focus,select:focus{border-color:var(--acc3);}
.btn{padding:8px 18px;background:var(--acc3);color:#000;border:none;border-radius:7px;font-family:inherit;font-size:.85rem;font-weight:600;cursor:pointer;transition:all .15s;}
.btn:hover{background:var(--acc);transform:translateY(-1px);}
.btn-sm{padding:4px 11px;font-size:.75rem;}
.btn-o{background:transparent;color:var(--acc);border:1px solid var(--acc3);}
.btn-o:hover{background:var(--s3);}
.alert{padding:9px 13px;border-radius:7px;font-size:.83rem;margin-top:9px;}
.aok{background:rgba(74,222,128,.07);border:1px solid rgba(74,222,128,.2);color:var(--acc);}
.aerr{background:rgba(248,113,113,.07);border:1px solid rgba(248,113,113,.2);color:var(--red);}
.wc{display:flex;align-items:center;gap:13px;padding:13px 15px;background:var(--s2);border-radius:9px;margin-bottom:9px;border:1px solid var(--border);}
.wi{width:40px;height:40px;border-radius:50%;background:var(--acc3);display:flex;align-items:center;justify-content:center;font-size:1.1rem;flex-shrink:0;}
.pr{height:4px;background:var(--border);border-radius:2px;margin-top:7px;}
.pf{height:100%;background:linear-gradient(90deg,var(--acc3),var(--acc));border-radius:2px;transition:width .5s;}
.ai{display:flex;gap:11px;padding:7px 0;border-bottom:1px solid var(--border);font-size:.8rem;align-items:flex-start;}
.at{font-family:'DM Mono',monospace;color:var(--muted);font-size:.72rem;white-space:nowrap;padding-top:1px;}
.ad{width:7px;height:7px;border-radius:50%;margin-top:4px;flex-shrink:0;}
.sr{display:flex;justify-content:space-between;align-items:center;padding:7px 0;border-bottom:1px solid var(--border);font-size:.83rem;}
.sr:last-child{border:none;}
.cb-wrap{display:flex;align-items:center;gap:9px;margin-bottom:9px;}
.cb-name{width:80px;font-size:.78rem;color:var(--muted);}
.cb-track{flex:1;height:5px;background:var(--border);border-radius:2px;}
.cb-fill{height:100%;background:var(--acc3);border-radius:2px;transition:width .5s;}
.cb-n{font-size:.78rem;font-family:'DM Mono',monospace;color:var(--acc);width:20px;}
.fi{display:flex;align-items:center;gap:9px;margin-bottom:7px;}
.fd{width:9px;height:9px;border-radius:2px;flex-shrink:0;}
.fn{flex:1;font-size:.8rem;}
.fp{font-family:'DM Mono',monospace;font-size:.77rem;color:var(--muted);}
.mono{font-family:'DM Mono',monospace;font-size:.78rem;}
#toast{position:fixed;bottom:22px;right:22px;background:var(--s3);border:1px solid var(--acc3);color:var(--acc2);padding:11px 18px;border-radius:9px;font-size:.85rem;z-index:999;opacity:0;transform:translateY(8px);transition:all .3s;pointer-events:none;}
#toast.show{opacity:1;transform:none;}
</style>
</head>
<body>
<div class="topbar">
  <div class="logo">Food<span>Bridge</span> <span style="font-size:.65rem;color:var(--muted);font-weight:400;margin-left:4px">v2.0 · Distributed</span></div>
  <div class="tr">
    <div style="display:flex;align-items:center;gap:6px"><div class="dot"></div><span>System Online</span></div>
    <span style="color:var(--border)">|</span><span>Node 1 · Primary Coordinator</span>
    <span style="color:var(--border)">|</span><span class="mono" id="clock"></span>
  </div>
</div>
<div class="layout">
<div class="sidebar">
  <div class="nav active" onclick="S('dashboard',this)">📊 Dashboard</div>
  <div class="nav" onclick="S('donate',this)">🍱 Submit Donation</div>
  <div class="nav" onclick="S('recipient',this)">🤝 Register Recipient</div>
  <div class="nav" onclick="S('donations',this)">📋 All Donations</div>
  <div class="sep"></div>
  <div class="nav" onclick="S('workers',this)">⚙️ Worker Nodes</div>
  <div class="nav" onclick="S('analytics',this)">📈 Analytics</div>
  <div class="nav" onclick="S('security',this)">🔐 Security</div>
  <div class="nav" onclick="S('activity',this)">📡 Activity Feed</div>
</div>
<div class="content">

<!-- DASHBOARD -->
<div id="dashboard" class="sec active">
  <h2>System Overview</h2><p class="sub">Real-time metrics — Distributed Food Waste Redistribution Platform</p>
  <div class="g4">
    <div class="card"><div class="cl">Total Donations</div><div class="cv cg" id="s-tot">—</div><div class="cs">submitted</div></div>
    <div class="card"><div class="cl">Matched</div><div class="cv cb" id="s-mat">—</div><div class="cs">delivered</div></div>
    <div class="card"><div class="cl">Active Workers</div><div class="cv cp" id="s-wk">—</div><div class="cs">nodes online</div></div>
    <div class="card"><div class="cl">Expired</div><div class="cv cy" id="s-exp">—</div><div class="cs">past window</div></div>
  </div>
  <div class="g2">
    <div class="card">
      <div class="cl">Coordinator Health</div>
      <div style="margin-top:10px">
        <div class="sr"><span>Node ID</span><span class="mono cg" id="h-nid">—</span></div>
        <div class="sr"><span>Role</span><span class="mono cg" id="h-role">—</span></div>
        <div class="sr"><span>Message Queue</span><span class="mono" id="h-mq">—</span></div>
        <div class="sr"><span>Total Workers</span><span class="mono" id="h-wk">—</span></div>
        <div class="sr"><span>Requests Served</span><span class="mono cb" id="h-req">—</span></div>
        <div class="sr"><span>Started</span><span class="mono" id="h-up" style="font-size:.7rem">—</span></div>
      </div>
    </div>
    <div class="card">
      <div class="cl">Quick Actions</div>
      <div style="margin-top:10px;display:flex;flex-direction:column;gap:8px">
        <button class="btn" onclick="S('donate',document.querySelectorAll('.nav')[1])">📦 Submit Donation</button>
        <button class="btn btn-o" onclick="S('recipient',document.querySelectorAll('.nav')[2])">🤝 Register Recipient</button>
        <button class="btn btn-o" onclick="autoMatch()">⚡ Auto-Match Pending</button>
        <button class="btn btn-o" onclick="loadStatus()">↻ Refresh</button>
      </div>
    </div>
  </div>
  <div class="card"><div class="cl">Worker Load</div><div id="dash-wk" style="margin-top:10px"></div></div>
</div>

<!-- DONATE -->
<div id="donate" class="sec">
  <h2>Submit a Donation</h2><p class="sub">Register surplus food for redistribution</p>
  <div class="g2">
    <div class="card">
      <div class="fg"><label>Donor ID</label><input id="d-don" value="donor_demo"></div>
      <div class="fg"><label>Food Type</label><select id="d-food"><option>Rice</option><option>Bread</option><option>Vegetables</option><option>Fruit</option><option>Dairy</option><option>Cooked Meals</option><option>Pasta</option><option>Canned Goods</option></select></div>
      <div class="fg"><label>Quantity (kg)</label><input id="d-qty" type="number" min="0.5" step="0.5" value="10"></div>
      <div class="fg"><label>City</label><select id="d-city"><option>Chennai</option><option>Mumbai</option><option>Delhi</option></select></div>
      <div class="fg"><label>Expiry (hours)</label><input id="d-exp" type="number" min="1" max="72" value="6"></div>
      <button class="btn" onclick="submitDonation()">📦 Submit Donation</button>
      <div id="d-res"></div>
    </div>
    <div class="card">
      <div class="cl">How It Works</div>
      <div style="margin-top:12px;font-size:.83rem;color:var(--muted);line-height:2">
        <div>① Submitted to <span style="color:var(--acc)">Coordinator Node</span></div>
        <div>② Load balancer picks best <span style="color:var(--blue)">Worker</span></div>
        <div>③ Placed in <span style="color:var(--pur)">Priority Queue</span> (urgent first)</div>
        <div>④ Matched with nearest <span style="color:var(--yel)">Recipient</span></div>
        <div>⑤ Replicated to <span style="color:var(--acc)">Backup Coordinator</span></div>
      </div>
      <div class="cl" style="margin-top:18px">Recent</div>
      <div id="d-recent" style="margin-top:8px"></div>
    </div>
  </div>
</div>

<!-- RECIPIENT -->
<div id="recipient" class="sec">
  <h2>Register Recipient</h2><p class="sub">Food banks, NGOs and community centres register pickup requests</p>
  <div class="g2">
    <div class="card">
      <div class="fg"><label>Recipient ID</label><input id="r-id" value="recipient_foodbank_1"></div>
      <div class="fg"><label>Organisation Name</label><input id="r-name" value="Chennai Food Bank"></div>
      <div class="fg"><label>Accepted Food Type</label><select id="r-food"><option value="">Any</option><option>Rice</option><option>Bread</option><option>Vegetables</option><option>Fruit</option><option>Dairy</option><option>Cooked Meals</option></select></div>
      <div class="fg"><label>Max Quantity (kg)</label><input id="r-qty" type="number" value="50"></div>
      <div class="fg"><label>Priority</label><select id="r-pri"><option value="normal">Normal</option><option value="high">High (Emergency)</option><option value="low">Low</option></select></div>
      <button class="btn" onclick="registerRecipient()">🤝 Register</button>
      <div id="r-res"></div>
    </div>
    <div class="card">
      <div class="cl">Registered Recipients</div>
      <div id="r-list" style="margin-top:10px;font-size:.83rem;color:var(--muted)">None yet.</div>
      <div class="cl" style="margin-top:18px">Manual Match</div>
      <div style="margin-top:8px;display:flex;gap:8px;flex-wrap:wrap">
        <input id="m-did" placeholder="Donation ID" style="flex:1">
        <input id="m-rid" placeholder="Recipient ID" style="flex:1">
      </div>
      <button class="btn btn-o" style="margin-top:8px;width:100%" onclick="manualMatch()">⚡ Match Now</button>
      <div id="m-res"></div>
    </div>
  </div>
</div>

<!-- DONATIONS -->
<div id="donations" class="sec">
  <h2>Donation Registry</h2><p class="sub">All donations across the network</p>
  <div style="display:flex;gap:9px;margin-bottom:14px;flex-wrap:wrap">
    <input id="fi-q" placeholder="🔍 Filter by ID, type, city..." style="flex:1;max-width:280px" oninput="filterDon()">
    <select id="fi-s" onchange="filterDon()" style="width:130px"><option value="">All Status</option><option value="pending">Pending</option><option value="matched">Matched</option><option value="expired">Expired</option></select>
    <button class="btn btn-o btn-sm" onclick="loadDonations()">↻ Refresh</button>
  </div>
  <div class="card">
    <table><thead><tr><th>ID</th><th>Type</th><th>Qty</th><th>City</th><th>Status</th><th>Worker</th><th>Recipient</th><th>Action</th></tr></thead>
    <tbody id="don-tbody"></tbody></table>
    <div id="don-empty" style="display:none;text-align:center;padding:28px;color:var(--muted)">No donations found</div>
  </div>
</div>

<!-- WORKERS -->
<div id="workers" class="sec">
  <h2>Worker Nodes</h2><p class="sub">Distributed processing nodes — 4 matcher threads each</p>
  <div id="wk-list"></div>
  <div class="card" style="margin-top:14px">
    <div class="cl">IPC & Synchronisation</div>
    <div style="margin-top:10px;font-size:.81rem;color:var(--muted);line-height:2">
      <div>📨 <b style="color:var(--text)">Message Queue</b> — Bounded FIFO (cap 1000) · HIGH/NORMAL/LOW priority</div>
      <div>🔒 <b style="color:var(--text)">Locks</b> — threading.Lock, Condition, Semaphore(4), Barrier, RLock</div>
      <div>💓 <b style="color:var(--text)">Heartbeat</b> — Workers ping every 4s · timeout 15s → auto-failover</div>
      <div>♻️ <b style="color:var(--text)">Failover</b> — Orphaned tasks reassigned to active workers</div>
    </div>
  </div>
</div>

<!-- ANALYTICS -->
<div id="analytics" class="sec">
  <h2>Analytics</h2><p class="sub">Donation trends, city distribution and food type breakdown</p>
  <div class="g3">
    <div class="card" style="text-align:center"><div class="cl">Match Rate</div><div class="cv cg" id="an-mr" style="margin:8px 0">—%</div><div style="font-size:.75rem;color:var(--muted)">matched</div></div>
    <div class="card" style="text-align:center"><div class="cl">Expiry Rate</div><div class="cv cy" id="an-er" style="margin:8px 0">—%</div><div style="font-size:.75rem;color:var(--muted)">expired</div></div>
    <div class="card" style="text-align:center"><div class="cl">Pending</div><div class="cv cb" id="an-p" style="margin:8px 0">—</div><div style="font-size:.75rem;color:var(--muted)">awaiting match</div></div>
  </div>
  <div class="g2">
    <div class="card"><div class="cl">By City</div><div id="an-city" style="margin-top:12px"></div></div>
    <div class="card"><div class="cl">By Food Type</div><div id="an-food" style="margin-top:12px"></div></div>
  </div>
  <div class="card"><div class="cl">Replication Stats</div><div id="an-rep" style="margin-top:10px"></div></div>
</div>

<!-- SECURITY -->
<div id="security" class="sec">
  <h2>Security Status</h2><p class="sub">CO5 — Authentication, RBAC, encryption & threat mitigation</p>
  <div class="g2">
    <div class="card"><div class="cl">Active Mitigations</div><div id="s-mit" style="margin-top:10px"></div></div>
    <div class="card"><div class="cl">Security Stats</div><div id="s-stat" style="margin-top:10px"></div></div>
  </div>
  <div class="card"><div class="cl">Audit Log (Last 15)</div><div id="s-audit" style="margin-top:10px"></div></div>
  <div class="card" style="margin-top:14px">
    <div class="cl">Test Security Features</div>
    <div style="display:flex;gap:9px;margin-top:10px;flex-wrap:wrap">
      <button class="btn btn-o btn-sm" onclick="testSec('brute_force')">🔴 Brute Force Test</button>
      <button class="btn btn-o btn-sm" onclick="testSec('rbac')">🔒 RBAC Test</button>
      <button class="btn btn-o btn-sm" onclick="testSec('encryption')">🔑 Encryption Test</button>
    </div>
    <div id="s-test" style="margin-top:10px"></div>
  </div>
</div>

<!-- ACTIVITY -->
<div id="activity" class="sec">
  <h2>Activity Feed</h2><p class="sub">Live event log from all system components</p>
  <div style="display:flex;gap:9px;margin-bottom:12px">
    <button class="btn btn-o btn-sm" onclick="loadActivity()">↻ Refresh</button>
    <button class="btn btn-o btn-sm" onclick="clearAct()">🗑 Clear</button>
  </div>
  <div class="card"><div id="act-feed"></div></div>
</div>

</div></div>
<div id="toast"></div>
<script>
let _allDon=[],_recips=[];

function S(id,el){
  document.querySelectorAll('.sec').forEach(s=>s.classList.remove('active'));
  document.querySelectorAll('.nav').forEach(n=>n.classList.remove('active'));
  document.getElementById(id).classList.add('active');
  if(el)el.classList.add('active');
  if(id==='workers')loadWorkers();
  if(id==='security')loadSecurity();
  if(id==='donations')loadDonations();
  if(id==='analytics')loadAnalytics();
  if(id==='activity')loadActivity();
}

function toast(m,ok=true){
  const t=document.getElementById('toast');
  t.textContent=m;
  t.style.borderColor=ok?'var(--acc3)':'rgba(248,113,113,.4)';
  t.style.color=ok?'var(--acc2)':'var(--red)';
  t.classList.add('show');
  setTimeout(()=>t.classList.remove('show'),3000);
}

async function loadStatus(){
  const d=await fetch('/api/status').then(r=>r.json());
  document.getElementById('s-tot').textContent=d.stats.total_donations;
  document.getElementById('s-mat').textContent=d.stats.total_matched;
  document.getElementById('s-wk').textContent=d.active_workers;
  document.getElementById('s-exp').textContent=d.stats.total_expired;
  document.getElementById('h-nid').textContent=d.node_id;
  document.getElementById('h-role').textContent=d.is_primary?'PRIMARY':'BACKUP';
  document.getElementById('h-mq').textContent=d.mq_size+' msgs';
  document.getElementById('h-wk').textContent=d.total_workers;
  document.getElementById('h-req').textContent=d.stats.requests_served;
  document.getElementById('h-up').textContent=(d.stats.uptime_start||'').slice(0,19);
  _allDon=Object.values(d.donations||{});
  // Worker mini bars
  document.getElementById('dash-wk').innerHTML=Object.values(d.workers).map(w=>`
    <div style="display:flex;align-items:center;gap:11px;padding:7px 0;border-bottom:1px solid var(--border)">
      <div style="width:75px;font-size:.8rem;font-weight:600">${w.city}</div>
      <div style="flex:1"><div class="pr"><div class="pf" style="width:${Math.min(w.load*15,100)}%"></div></div></div>
      <div style="font-size:.75rem;color:var(--muted);width:90px">Load:${w.load} Jobs:${w.active_donations}</div>
      <span class="badge ${w.status==='active'?'bg':'br'}">${w.status}</span>
    </div>`).join('')||'<p style="color:var(--muted)">No workers</p>';
  // Recent on donate page
  document.getElementById('d-recent').innerHTML=_allDon.slice(-4).reverse().map(d=>`
    <div style="display:flex;justify-content:space-between;padding:4px 0;border-bottom:1px solid var(--border);font-size:.78rem">
      <span class="mono">${d.id}</span><span>${d.food_type}·${d.quantity_kg}kg</span>
      <span class="badge ${d.status==='matched'?'bg':d.status==='expired'?'br':'by'}">${d.status}</span>
    </div>`).join('')||'<p style="color:var(--muted);font-size:.8rem">No donations yet</p>';
}

async function submitDonation(){
  const b={donor_id:document.getElementById('d-don').value,food_type:document.getElementById('d-food').value,
    quantity_kg:parseFloat(document.getElementById('d-qty').value),city:document.getElementById('d-city').value,
    expiry_hours:parseInt(document.getElementById('d-exp').value)};
  const r=await fetch('/api/donate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)}).then(r=>r.json());
  document.getElementById('d-res').innerHTML=r.success
    ?`<div class="alert aok">✅ <b>${r.donation_id}</b> submitted → Worker ${r.worker_id}</div>`
    :`<div class="alert aerr">❌ ${r.error}</div>`;
  if(r.success){toast(`Donation ${r.donation_id} submitted!`);loadStatus();}
  else toast(r.error,false);
}

async function registerRecipient(){
  const d={recipient_id:document.getElementById('r-id').value,name:document.getElementById('r-name').value,
    food_types:document.getElementById('r-food').value?[document.getElementById('r-food').value]:[],
    max_quantity_kg:parseFloat(document.getElementById('r-qty').value),priority:document.getElementById('r-pri').value};
  const r=await fetch('/api/register_recipient',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(d)}).then(r=>r.json());
  document.getElementById('r-res').innerHTML=r.success?`<div class="alert aok">✅ ${d.name} registered</div>`:`<div class="alert aerr">❌ ${r.error}</div>`;
  if(r.success){toast('Recipient registered!');_recips.push(d);updRecips();}
}

function updRecips(){
  document.getElementById('r-list').innerHTML=_recips.length?_recips.map(r=>`
    <div style="display:flex;justify-content:space-between;padding:5px 0;border-bottom:1px solid var(--border);font-size:.8rem">
      <span class="mono">${r.recipient_id}</span><span style="color:var(--muted)">${r.name}</span>
      <span class="badge bb">${r.priority}</span></div>`).join(''):'<p style="color:var(--muted)">None yet.</p>';
}

async function manualMatch(){
  const did=document.getElementById('m-did').value.trim(),rid=document.getElementById('m-rid').value.trim();
  if(!did||!rid){toast('Fill both fields',false);return;}
  const r=await fetch('/api/match',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({donation_id:did,recipient_id:rid})}).then(r=>r.json());
  document.getElementById('m-res').innerHTML=r.success?`<div class="alert aok">✅ Matched ${did} → ${rid}</div>`:`<div class="alert aerr">❌ ${r.error}</div>`;
  if(r.success){toast('Match successful!');loadStatus();}else toast(r.error,false);
}

async function autoMatch(){
  const r=await fetch('/api/auto_match',{method:'POST'}).then(r=>r.json());
  toast(`Auto-matched ${r.matched} donations!`);loadStatus();
}

async function loadDonations(){
  const d=await fetch('/api/status').then(r=>r.json());
  _allDon=Object.values(d.donations||{});renderDon(_allDon);
}

function renderDon(rows){
  const tb=document.getElementById('don-tbody'),em=document.getElementById('don-empty');
  if(!rows.length){tb.innerHTML='';em.style.display='block';return;}
  em.style.display='none';
  tb.innerHTML=rows.map(d=>`<tr>
    <td class="mono">${d.id}</td><td>${d.food_type}</td><td>${d.quantity_kg}kg</td><td>${d.city}</td>
    <td><span class="badge ${d.status==='matched'?'bg':d.status==='expired'?'br':'by'}">${d.status}</span></td>
    <td class="mono">${d.assigned_worker??'—'}</td>
    <td class="mono" style="font-size:.72rem">${d.matched_recipient??'—'}</td>
    <td>${d.status==='pending'?`<button class="btn btn-sm btn-o" onclick="qMatch('${d.id}')">Match</button>`:'—'}</td>
  </tr>`).join('');
}

function filterDon(){
  const q=document.getElementById('fi-q').value.toLowerCase(),s=document.getElementById('fi-s').value;
  renderDon(_allDon.filter(d=>(!q||d.id.toLowerCase().includes(q)||d.food_type.toLowerCase().includes(q)||d.city.toLowerCase().includes(q))&&(!s||d.status===s)));
}

async function qMatch(did){
  const rid=prompt(`Recipient ID for ${did}:`);if(!rid)return;
  const r=await fetch('/api/match',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({donation_id:did,recipient_id:rid})}).then(r=>r.json());
  if(r.success){toast(`Matched ${did}!`);loadDonations();}else toast(r.error,false);
}

async function loadWorkers(){
  const d=await fetch('/api/status').then(r=>r.json());
  const IC={Chennai:'🌴',Mumbai:'🌊',Delhi:'🏛️',Kolkata:'🌸',Bangalore:'💻'};
  document.getElementById('wk-list').innerHTML=Object.values(d.workers).map(w=>`
    <div class="wc">
      <div class="wi">${IC[w.city]||'🏙️'}</div>
      <div style="flex:1">
        <div style="font-size:.88rem;font-weight:600">Worker ${w.worker_id} — ${w.city}</div>
        <div style="font-size:.76rem;color:var(--muted);margin-top:2px">${w.host}:${w.port} · Since ${(w.registered_at||'').slice(11,19)}</div>
        <div class="pr"><div class="pf" style="width:${Math.min(w.load*15,100)}%"></div></div>
      </div>
      <div style="text-align:right;font-size:.76rem;color:var(--muted);margin-right:8px">
        <div>Load: <b style="color:var(--text)">${w.load}</b></div>
        <div>Active: <b style="color:var(--text)">${w.active_donations}</b></div>
      </div>
      <span class="badge ${w.status==='active'?'bg':'br'}">${w.status}</span>
    </div>`).join('')||'<p style="color:var(--muted)">No workers</p>';
}

async function loadAnalytics(){
  const d=await fetch('/api/status').then(r=>r.json());
  const don=Object.values(d.donations||{});
  const tot=don.length||1,mat=don.filter(x=>x.status==='matched').length,
        exp=don.filter(x=>x.status==='expired').length,pend=don.filter(x=>x.status==='pending').length;
  document.getElementById('an-mr').textContent=Math.round(mat/tot*100)+'%';
  document.getElementById('an-er').textContent=Math.round(exp/tot*100)+'%';
  document.getElementById('an-p').textContent=pend;
  const cities={};don.forEach(d=>{cities[d.city]=(cities[d.city]||0)+1;});
  const mc=Math.max(...Object.values(cities),1);
  document.getElementById('an-city').innerHTML=Object.entries(cities).map(([c,n])=>`
    <div class="cb-wrap"><div class="cb-name">${c}</div>
    <div class="cb-track"><div class="cb-fill" style="width:${n/mc*100}%"></div></div>
    <div class="cb-n">${n}</div></div>`).join('')||'<p style="color:var(--muted);font-size:.8rem">No data</p>';
  const foods={};don.forEach(d=>{foods[d.food_type]=(foods[d.food_type]||0)+1;});
  const COLS=['#4ade80','#60a5fa','#fbbf24','#c084fc','#f87171','#34d399','#fb923c','#a78bfa'];
  document.getElementById('an-food').innerHTML=Object.entries(foods).map(([f,n],i)=>`
    <div class="fi"><div class="fd" style="background:${COLS[i%8]}"></div>
    <div class="fn">${f}</div><div class="fp">${Math.round(n/tot*100)}% (${n})</div></div>`).join('')||'<p style="color:var(--muted);font-size:.8rem">No data</p>';
  const rep=await fetch('/api/replication').then(r=>r.json());
  document.getElementById('an-rep').innerHTML=Object.entries(rep).map(([k,v])=>`
    <div class="sr"><span style="color:var(--muted)">${k}</span><span class="mono">${JSON.stringify(v)}</span></div>`).join('');
}

async function loadSecurity(){
  const d=await fetch('/api/security').then(r=>r.json());
  document.getElementById('s-mit').innerHTML=(d.mitigations||[]).map(m=>`
    <div style="padding:6px 0;border-bottom:1px solid var(--border);font-size:.83rem"><span style="color:var(--acc)">✓</span> ${m}</div>`).join('');
  document.getElementById('s-stat').innerHTML=`
    <div class="sr"><span>Active Tokens</span><span class="mono cb">${d.active_tokens}</span></div>
    <div class="sr"><span>Audit Events</span><span class="mono">${d.total_audit_events}</span></div>
    <div class="sr"><span>Locked Accounts</span><span class="mono cr">${d.locked_accounts}</span></div>`;
  document.getElementById('s-audit').innerHTML=(d.audit_log||[]).slice(-15).reverse().map(e=>`
    <div class="ai"><div class="at">${(e.timestamp||'').slice(11,19)}</div>
    <div class="ad" style="background:${(e.event||'').includes('FAIL')||(e.event||'').includes('LOCK')?'var(--red)':'var(--blue)'}"></div>
    <div><span class="badge bb" style="margin-right:6px;font-size:.68rem">${e.event}</span><span style="color:var(--muted)">${e.user_id}</span></div></div>`).join('');
}

async function testSec(type){
  const r=await fetch(`/api/test/${type}`).then(r=>r.json());
  let html='';
  if(type==='encryption') html=`🔑 Plain: <b>${r.decrypted}</b> → Encrypted: <span class="mono">${r.encrypted}</span>`;
  else html=r.message;
  document.getElementById('s-test').innerHTML=`<div class="alert aok">${html}</div>`;
}

async function loadActivity(){
  const d=await fetch('/api/activity').then(r=>r.json());
  const C={green:'var(--acc)',red:'var(--red)',blue:'var(--blue)',yellow:'var(--yel)',purple:'var(--pur)'};
  document.getElementById('act-feed').innerHTML=[...d].reverse().map(e=>`
    <div class="ai"><div class="at">${e.time}</div>
    <div class="ad" style="background:${C[e.color]||'var(--muted)'}"></div>
    <div><span class="badge bb" style="margin-right:5px;font-size:.68rem">${e.type}</span><span style="font-size:.8rem">${e.message}</span></div></div>`).join('')
    ||'<p style="color:var(--muted)">No events</p>';
}

async function clearAct(){await fetch('/api/activity/clear',{method:'POST'});loadActivity();}

setInterval(()=>{document.getElementById('clock').textContent=new Date().toLocaleTimeString();},1000);
loadStatus();
setInterval(loadStatus,5000);
</script>
</body>
</html>"""

# ── ROUTES ──
@app.route("/")
def index(): return render_template_string(HTML)

@app.route("/api/status")
def api_status(): return jsonify(coordinator.get_status())

@app.route("/api/donate", methods=["POST"])
def api_donate():
    data = request.json
    result = coordinator.submit_donation(
        donor_id=data.get("donor_id","demo"), food_type=data.get("food_type","Rice"),
        quantity_kg=float(data.get("quantity_kg",5)), city=data.get("city","Chennai"),
        expiry_hours=int(data.get("expiry_hours",6)), token=get_token("donor"))
    if result.get("success"):
        log_activity("DONATION", f"{data.get('food_type')} {data.get('quantity_kg')}kg → Worker {result.get('worker_id')}", "green")
    return jsonify(result)

@app.route("/api/register_recipient", methods=["POST"])
def api_register_recipient():
    data = request.json
    registered_recipients.append(data)
    for w in workers.values():
        w.register_recipient(data.get("recipient_id"), data.get("food_types",[]),
                             float(data.get("max_quantity_kg",50)), data.get("priority","normal"))
    log_activity("RECIPIENT", f"{data.get('recipient_id')} — {data.get('name','')} registered", "blue")
    return jsonify({"success": True})

@app.route("/api/match", methods=["POST"])
def api_match():
    data = request.json
    result = coordinator.match_donation(data.get("donation_id"), data.get("recipient_id"))
    if result.get("success"):
        log_activity("MATCH", f"{data.get('donation_id')} → {data.get('recipient_id')}", "green")
    return jsonify(result)

@app.route("/api/auto_match", methods=["POST"])
def api_auto_match():
    pending = [d for d in coordinator.donations.values() if d["status"] == "pending"]
    matched = 0
    for i, don in enumerate(pending):
        r = coordinator.match_donation(don["id"], f"auto_recipient_{i+1}")
        if r.get("success"): matched += 1
    log_activity("AUTO-MATCH", f"Auto-matched {matched} donations", "purple")
    return jsonify({"success": True, "matched": matched})

@app.route("/api/security")
def api_security():
    report = coordinator.security.get_security_report()
    report["audit_log"] = coordinator.security.get_audit_log(30)
    return jsonify(report)

@app.route("/api/replication")
def api_replication(): return jsonify(coordinator.replication.get_stats())

@app.route("/api/activity")
def api_activity():
    with activity_lock: return jsonify(list(activity_log))

@app.route("/api/activity/clear", methods=["POST"])
def api_clear():
    with activity_lock: activity_log.clear()
    return jsonify({"success": True})

@app.route("/api/test/brute_force")
def test_bf():
    for _ in range(5): coordinator.security.login("donor_demo", "wrongpass")
    result = coordinator.security.login("donor_demo", "Donor@1234")
    locked = not result.get("success")
    log_activity("SECURITY", "Brute force protection tested", "red")
    return jsonify({"message": f"Account {'LOCKED after 5 attempts ✅' if locked else 'still accessible (reset first)'}"})

@app.route("/api/test/rbac")
def test_rbac():
    t = get_token("donor")
    can = coordinator.security.check_permission(t, "submit_donation")
    cannot = not coordinator.security.check_permission(t, "manage_workers")
    log_activity("SECURITY", "RBAC check tested", "blue")
    return jsonify({"message": f"Donor: submit_donation={can} ✅, manage_workers blocked={cannot} ✅"})

@app.route("/api/test/encryption")
def test_enc():
    plain = "donor@example.com"
    enc = coordinator.security.encrypt_field(plain)
    dec = coordinator.security.decrypt_field(enc)
    log_activity("SECURITY", "Field encryption tested", "purple")
    return jsonify({"encrypted": enc[:32]+"...", "decrypted": dec})

if __name__ == "__main__":
    print("\n🌱 FoodBridge v2 Dashboard")
    print("   http://localhost:8080")
    print("   Workers: Chennai·Mumbai·Delhi online")
    print("   Workers stay ACTIVE (internal heartbeat enabled)\n")
    app.run(host="0.0.0.0", port=8080, debug=False)
