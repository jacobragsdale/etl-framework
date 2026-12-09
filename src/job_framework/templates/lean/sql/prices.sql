-- The day's closing prices. SQL Server binds the run's day as %(as_of_date)s.
SELECT security_id, price_date, close_price AS close
FROM dbo.prices
WHERE price_date = %(as_of_date)s
