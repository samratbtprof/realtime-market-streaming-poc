from database.db_writer import get_connection

try:
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database(), current_user;")
            result = cur.fetchone()

            print("Database connection successful!")
            print("Database:", result[0])
            print("User:", result[1])

except Exception as error:
    print("Database connection failed:", error)