-- Correctness checks used in the benchmark and the integration test.

-- Duplicate ledger rows (must be 0)
SELECT count(*) AS duplicate_events
FROM (SELECT account_id, event_id FROM ledger GROUP BY account_id, event_id HAVING count(*) > 1) d;

-- Out-of-order updates per account (must be 0):
-- a row whose seq is lower than a seq already applied for the same account.
WITH firsts AS (
  SELECT DISTINCT ON (event_id) id, account_id, seq
  FROM ledger
  ORDER BY event_id, id
)
SELECT count(*) AS out_of_order
FROM (
  SELECT seq,
         max(seq) OVER (PARTITION BY account_id ORDER BY id
                        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev_max
  FROM firsts
) t
WHERE seq < prev_max;

-- Balance drift: account balance vs sum of its ledger rows (must be 0 rows)
SELECT a.account_id, a.balance, s.total
FROM accounts a
JOIN (SELECT account_id, sum(amount) AS total FROM ledger GROUP BY account_id) s USING (account_id)
WHERE a.balance <> s.total;

-- Design B: accounts currently parked behind the retry topic
SELECT account_id, count(*) AS parked, min(parked_at) AS oldest
FROM parked_events
GROUP BY account_id
ORDER BY parked DESC;

-- Ingest-to-ledger latency percentiles for the last run, hot account vs others
SELECT account_id = 'merchant-001' AS hot,
       count(*) AS rows,
       percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM created_at - produced_at)) AS p50_s,
       percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM created_at - produced_at)) AS p99_s
FROM ledger
WHERE created_at > now() - interval '10 minutes'
GROUP BY 1;
