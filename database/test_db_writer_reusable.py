
from database.db_writer_reusable import DatabaseWriter

db = DatabaseWriter()

try:
    db.connect()
    print("Database connection successful!")

    test_trade = {
        "timestamp": "2026-11-28T12:00:00+05:30",
        "symbol": "BTC/USD",
        "side": "buy",
        "price": 90000.50,
        "qty": 0.001,
        "trade_id": 999999999999998
    }

    db.insert_trade(test_trade)
    print("Test trade inserted successfully!")

finally:
    db.close()
    print("Database connection closed.")
