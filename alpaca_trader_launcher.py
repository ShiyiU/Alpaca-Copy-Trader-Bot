import threading
import webview
import uvicorn
from alpaca_trader_app import app

def start_server():
    uvicorn.run(app, host="127.0.0.1", port=8000, reload=False)

if __name__ == '__main__':
    # Start FastAPI in a background thread
    api_thread = threading.Thread(target=start_server, daemon=True)
    api_thread.start()

    window = webview.create_window(
        title="Alpaca Copy Trading Bot", 
        url="http://127.0.0.1:8000",
        width=1024,
        height=768,
        min_size=(800, 600),
        confirm_close=True
    )
    webview.start(icon='static/favicon.ico')