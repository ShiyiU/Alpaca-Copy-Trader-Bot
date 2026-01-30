from alpaca.trading.client import TradingClient
from alpaca.trading.enums import OrderSide, OrderStatus, TimeInForce
from alpaca.trading.requests import GetOrdersRequest, MarketOrderRequest
from alpaca.trading.stream import TradingStream
from datetime import datetime, timezone, timedelta
from fastapi import FastAPI, Form, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from pathlib import Path
import asyncio
import json
import sys
import uuid

app = FastAPI()

# Handle static files when packaged with PyInstaller
BASE_DIR = Path(getattr(sys, "_MEIPASS", Path(__file__).parent))
app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")
# uvicorn "alpaca test trader":app --reload
# Leader's API keys
LEADER_KEYS = {"api_key": None, "secret_key": None}
SAVE_FILE = Path("polling_state.json")
FOLLOWERS_FILE = Path("copytrade_followers.json")

def load_followers():
    if FOLLOWERS_FILE.exists():
        with FOLLOWERS_FILE.open("r") as f:
            return json.load(f)
    return []

def save_followers(followers):
    with FOLLOWERS_FILE.open("w") as f:
        json.dump(followers, f, indent=2)

# Convert UUIDs to strings (for saving)
def uuid_to_str(obj):
    if isinstance(obj, dict):
        return {str(k): uuid_to_str(v) for k, v in obj.items()}
    elif isinstance(obj, uuid.UUID):
        return str(obj)
    return obj

# Convert strings back to UUIDs (for loading)
# Only convert keys/values that are actual UUIDs
def str_to_uuid(obj):
    if not isinstance(obj, dict):
        return obj
    new_obj = {}
    for k, v in obj.items():
        try:
            leader_id = uuid.UUID(k)
        except ValueError:
            # Not a UUID key (e.g., timestamp), leave as string
            leader_id = k
        # If the value is a dict mapping follower_api_key -> order_id
        if isinstance(v, dict):
            new_obj[leader_id] = {}
            for fk, fv in v.items():
                try:
                    new_obj[leader_id][fk] = uuid.UUID(fv)
                except (ValueError, TypeError):
                    new_obj[leader_id][fk] = fv
        else:
            new_obj[leader_id] = v
    return new_obj

def save_bot_state(active_orders, timestamp_lower_bound):
  data = {
    "active_orders": uuid_to_str(active_orders),
    "timestamp_lower_bound": timestamp_lower_bound
  }
  with SAVE_FILE.open("w") as f: 
    json.dump(data, f)

def load_bot_state():
  if SAVE_FILE.exists():
    with SAVE_FILE.open("r") as f:
      data = json.load(f)
      active_orders = str_to_uuid(data.get("active_orders", {})) 
      timestamp_lower_bound = data.get("timestamp_lower_bound", get_timestamp_now())
      return active_orders, timestamp_lower_bound
  else:
    return {}, get_timestamp_now()

def get_timestamp_now():
    last_ts = datetime.now(timezone.utc)
    # subtract 1 or 10 milliseconds for inclusive 'after'
    inclusive_ts = last_ts - timedelta(milliseconds=1)
    # ISO 8601 with milliseconds, ending with Z for UTC
    return inclusive_ts.isoformat(timespec="milliseconds").replace("+00:00", "Z")

def get_oldest_timestamp(orders):
    if not orders:
        return get_timestamp_now()
    # Step 1: Find the oldest order
    latest_order = min(orders, key=lambda o: o.created_at)
    # Step 2: Subtract 1 millisecond to make inclusive
    inclusive_ts = latest_order.created_at - timedelta(milliseconds=1)
    # Step 3: Convert back to ISO string for Alpaca (milliseconds precision)
    inclusive_iso = inclusive_ts.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return inclusive_iso

# Control Flags
bot_active = False
bot_task = None
logs = []
followers = load_followers()
active_orders, timestamp_lower_bound = load_bot_state()
follower_clients = {x["api_key"]: {"label": x["label"], "client": TradingClient(x["api_key"], x["secret_key"], paper=True)} for x in followers}
paper_trade_switch = True

async def mirror_order(symbol, qty, side):
    order = MarketOrderRequest(
      symbol=symbol,
      qty=qty,
      side=side,
      time_in_force=TimeInForce.DAY
    )

    order_ids = {}
    for client_key in follower_clients.keys():
      submitted_order = follower_clients[client_key]["client"].submit_order(order)
      order_logs = f"{datetime.now().strftime('%H:%M:%S')} Mirrored {side.value.upper()} {order.qty} {order.symbol} on {follower_clients[client_key]["label"]}"
      logs.append(order_logs)
      order_ids[client_key] = submitted_order.id
    return order_ids

async def cancel_orders(main_order):
  follower_orders = active_orders[main_order.id]
  for client_key in follower_orders.keys():
    follower_clients[client_key]["client"].cancel_order_by_id(follower_orders[client_key])
    cancel_log = f"{datetime.now().strftime('%H:%M:%S')} Cancelled {main_order.side.value.upper()} {main_order.qty} {main_order.symbol} on {follower_clients[client_key]["label"]}"
    logs.append(cancel_log)

# --- Poll queued orders (outside market hours) ---
async def poll_orders():
  global timestamp_lower_bound
  leader_client = TradingClient(LEADER_KEYS["api_key"], LEADER_KEYS["secret_key"], paper=paper_trade_switch)

  while True:
    print("Polling")
    # 5 second polling interval
    await asyncio.sleep(2)
    try:
      # Get all open orders
      req_open = GetOrdersRequest(status="open", after=timestamp_lower_bound)
      open_orders = leader_client.get_orders(req_open)

      for o in open_orders:
        # Filter for new or accepted orders
        if o.status in ["new", "accepted"] and o.id not in active_orders:
          # Log the orders
          side = OrderSide.BUY if o.side.value.lower() == "buy" else OrderSide.SELL
          order_logs = f"{datetime.now().strftime('%H:%M:%S')} Leader placed {side.value.upper()} {o.qty} {o.symbol}"
          logs.append(order_logs)
          # Add to the open orders set
          active_orders[o.id] = await mirror_order(o.symbol, o.qty, o.side)

      # Get all closed orders
      req_closed = GetOrdersRequest(status="closed", after=timestamp_lower_bound)
      closed_orders = leader_client.get_orders(req_closed)

      for o in closed_orders:
        # Filter for canceled orders
        if o.status == "canceled" and o.id in active_orders:
          side = OrderSide.BUY if o.side.value.lower() == "buy" else OrderSide.SELL
          order_logs = f"{datetime.now().strftime('%H:%M:%S')} Leader cancelled {side.value.upper()} {o.qty} {o.symbol}"
          logs.append(order_logs)

          await cancel_orders(o)
          active_orders.pop(o.id, None)
        elif o.status == "filled":
          # It is possible that the order was accepted but not filled yet. If this happens, remove from open set and move on
          if o.id in active_orders:
            # The order to followers to buy/sell has already been sent, so no longer need to store this id
            active_orders.pop(o.id, None)
          else:
            # Otherwise, the order must be mirrored
            side = OrderSide.BUY if o.side.value.lower() == "buy" else OrderSide.SELL
            order_logs = f"{datetime.now().strftime('%H:%M:%S')} Leader placed {side.value.upper()} {o.qty} {o.symbol}"
            logs.append(order_logs)
            active_orders[o.id] = await mirror_order(o.symbol, o.qty, o.side)

      if open_orders or closed_orders:
        timestamp_lower_bound = get_oldest_timestamp(open_orders + closed_orders)
      else:
        print("no orders found")
      save_bot_state(active_orders, timestamp_lower_bound)
    except Exception as e: 
      print(e)
        
@app.get("/favicon.ico")
async def favicon():
    return FileResponse("static/favicon.ico")

@app.post("/set_keys")
async def set_keys(api_key: str = Form(...), secret_key: str = Form(...), paper_trading: bool = Form(True)):
    global LEADER_KEYS, paper_trade_switch
    LEADER_KEYS["api_key"] = api_key
    LEADER_KEYS["secret_key"] = secret_key
    paper_trade_switch = paper_trading 
    return {"status": "keys set"}

@app.post("/start")
async def start_bot():
    global bot_active, bot_task, logs, timestamp_lower_bound
    if bot_task is None or bot_task.done():
        bot_task = asyncio.create_task(poll_orders())
        bot_active = True
        logs.append(f'{datetime.now().strftime("%H:%M:%S")} Bot Started')
        return {"status": "Bot started"}
    else:
        bot_active = True
        return {"status": "Bot already running"}

@app.post("/stop")
async def stop_bot():
    global bot_active, bot_task
    bot_active = False
    bot_task.cancel()
    logs.append(f"{datetime.now().strftime("%H:%M:%S")} Bot Stopped")
    return {"status": "Bot stopped"}

@app.get("/logs")
async def get_logs():
    return JSONResponse(content=logs)  # return the logs as JSON

@app.get("/followers")
async def get_followers():
    return JSONResponse(content=followers)

@app.post("/add_follower")
async def add_follower(label: str = Form(...), api_key: str = Form(...), secret_key: str = Form(...)):
    try:
      client = TradingClient(api_key, secret_key, paper=True)
      client.get_account()
    except Exception as e: 
      logs.append(f"{datetime.now().strftime('%H:%M:%S')}: Failed to add follower {label}. Invalid API credentials.")
      raise HTTPException(status_code=400, detail="Invalid API credentials")

    follower_clients[api_key] = {"label": label, "client": client}
    follower = {"label": label, "api_key": api_key, "secret_key": secret_key}
    followers.append(follower)

    save_followers(followers)

    log = f"{datetime.now().strftime('%H:%M:%S')} Added {label} to the followers list"
    logs.append(log)
    return {"status": "added"}

@app.post("/remove_follower")
async def remove_follower(label: str = Form(...), api_key: str = Form(...)):
    global followers
    followers = [f for f in followers if f["label"] != label]

    follower_clients.pop(api_key, None)

    save_followers(followers)

    log = f"{datetime.now().strftime('%H:%M:%S')} Removed {label} from the followers list"
    logs.append(log)
    return {"status": "removed"}

@app.get("/", response_class=HTMLResponse)
async def index():
    return """
    <!DOCTYPE html>
    <html>
      <head>
        <title>Copy Trading Bot</title>
        <link rel="icon" href="/static/favicon.ico" type="image/x-icon">
        <style>
          html, body {
            height: 100%;
            margin: 0;
            display: flex;
            flex-direction: column;
            align-items: center;
            justify-content: center;
            font-family: sans-serif;
            text-align: center;
            background-color: #972524
          }

          h2, h4 {
            color: #FDCB17;
            font-size: 25px;
            margin: 8px 0;
          }

          h1 {
            color: #FDCB17;
            font-size: 40px;
          }

          h3 {
            color: #FDCB17;
            font-size: 25px;
            margin: 8px 0;
          }

          #logbox {
            width: 500px;
            height: 400px;           /* fixed height */
            border: 1px solid #ccc;  /* visible border */
            overflow-y: scroll;      /* vertical scroll */
            padding: 5px;
            background: #f9f9f9;
            font-family: monospace;
            margin-bottom: 10px;     /* spacing from other elements */
          }

          input, button {
            margin: 5px 0;
          }

          form, #followers-list {
            width: 200px;            /* align with logbox width */
            margin-bottom: 10px;
            color: #FDCB17
          }

          .bottom-right-image {
              position: fixed;       /* fix it relative to viewport */
              bottom: 20px;          /* distance from bottom */
              right: 20px;           /* distance from right */
              width: 100px;          /* set your desired width */
              height: auto;          /* keep aspect ratio */
              z-index: 1000;         /* make sure it’s on top */
          }

          .info-container {
              display: flex;          /* arrange children in a row */
              gap: 20px;              /* space between log box and followers */
              justify-content: center; /* center horizontally in page */
              align-items: flex-start; /* align top edges */
              margin-top: 20px;       /* some spacing from the top */
          }
        </style>
      </head>
      <body>
        <h1>Alpaca Copy Trading Bot</h1>
        <div class="button-container">
          <input id="leader_api" placeholder="Leader API Key" required>
          <input id="leader_secret" placeholder="Leader Secret Key" required>
          <button onclick="startBot()">Start Bot</button>
          <button onclick="stopBot()">Stop Bot</button>
          <label style="margin-left: 10px;">
            <input type="checkbox" id="paperTradeCheckbox"> Paper Trading
          </label>
        </div>
        
        <div class="info-container">
          <div class="logs-container">
            <h3>Logs</h3>
            <div id="logbox"></div>
          </div>

          <script>
            async function loadLogs() {
              let res = await fetch('/logs');
              let data = await res.json();
              let logbox = document.getElementById('logbox');
              logbox.innerHTML = data.join('<br>');
              logbox.scrollTop = logbox.scrollHeight; // auto-scroll
            }
            setInterval(loadLogs, 2000); // refresh
            loadLogs();
          </script>

          <div class="followers-container">
            <h4>Add Follower</h4>
            <form id="addForm">
              <input name="label" placeholder="Label" required>
              <input name="api_key" placeholder="API Key" required>
              <input name="secret_key" placeholder="Secret Key" required>
              <button type="submit">Add</button>
            </form>

            <h3>Followers</h3>
            <div id="followers-list"></div>

          </div>
        </div>
        <img src="/static/bnr.png" alt="Logo" class="bottom-right-image">

        <script>
        async function loadFollowers() {
          let res = await fetch('/followers');
          let data = await res.json();
          let div = document.getElementById('followers-list');
          div.innerHTML = data.map(f =>
            `<div>
              <b>${f.label}</b> 
              <button onclick="removeFollower('${f.label}', '${f.api_key}')">Remove</button>
            </div>`
          ).join('');
        }

        async function removeFollower(label, api_key) {
          let formData = new FormData();
          formData.append('label', label);
          formData.append('api_key', api_key);
          await fetch('/remove_follower', {method:'POST', body: formData});
          loadFollowers();
        }

        document.getElementById('addForm').onsubmit = async (e) => {
          e.preventDefault();
          let formData = new FormData(e.target);
          let res = await fetch('/add_follower', {method:'POST', body: formData});
          if (res.ok) {
            e.target.reset();
            loadFollowers();
          }
        }

        setInterval(loadFollowers, 2000);
        loadFollowers();
        </script>

        <script>
          function startBot() {
            const api = document.getElementById('leader_api').value;
            const secret = document.getElementById('leader_secret').value;
            const paper_trading = document.getElementById('paperTradeCheckbox').checked
            
            const formData = new FormData();
            formData.append('api_key', api);
            formData.append('secret_key', secret);
            formData.append('paper_trading', paper_trading)
            const paperTradeBool = formData.get('paper_trading') === 'on';
            formData.set('paper_trading', paperTradeBool);
            
            fetch('/set_keys', {
              method: 'POST',
              body: formData
            }).then(() => {
              // now actually start the bot logic
              fetch('/start', {method: 'POST'});
            });
          }

          function stopBot() {
            fetch('/stop', {method: 'POST'});
          }
        </script>
      </body>
    </html>
    """