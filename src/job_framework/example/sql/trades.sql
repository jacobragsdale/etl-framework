-- The day's trades. SQL Server binds the run's day as %(as_of_date)s.
SELECT trade_id, account_id, security_id, trade_date, side, quantity, price, booked_at
FROM dbo.trades
WHERE trade_date = %(as_of_date)s
