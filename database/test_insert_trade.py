
from database.db_writer import insert_trade

test_trade = {
    "timestamp": "2026-11-28T12:00:00+05:30",
    "symbol": "BTC/USD",
    "side": "buy",
    "price": 90000.50,
    "qty": 0.001,
    "trade_id": 999999999999999
}

try:
    insert_trade(test_trade)
    print("Test trade insertion completed.")

except Exception as error:
    print("Trade insertion failed:", error)
