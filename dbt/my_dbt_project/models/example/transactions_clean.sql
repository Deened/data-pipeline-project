SELECT
    transaction_id,
    user_id,
    amount,
    transaction_time,
    DATE(transaction_time) AS transaction_date
FROM public.transactions_raw
WHERE amount > 0
