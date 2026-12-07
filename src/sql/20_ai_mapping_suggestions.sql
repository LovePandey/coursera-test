-- AI-assisted chart-of-accounts mapping. When a local account shows up with no group
-- mapping, ai_classify proposes a group account from the account name and its booking
-- texts. Nothing is applied automatically: suggestions land as 'pending_review', a
-- controller approves, and the approved row goes into the CoA mapping file.
--
-- Labels are the group account codes with descriptions, so the model answers with a code.
-- Romanian, French, Spanish, Dutch and German account names all go in as-is.

CREATE TABLE IF NOT EXISTS kestrel.governance.mapping_suggestions (
  entity STRING, local_chart STRING, local_account STRING, local_account_name STRING,
  amount_eur DECIMAL(18,2), context STRING, suggested_group_account STRING,
  suggested_group_account_name STRING, status STRING, suggested_at TIMESTAMP,
  reviewed_by STRING, reviewed_at TIMESTAMP
);

MERGE INTO kestrel.governance.mapping_suggestions AS s
USING (
  WITH candidates AS (
    SELECT
      u.entity, u.local_chart, u.local_account, u.local_account_name, u.amount_eur,
      CONCAT(
        'Local ', u.local_chart, ' account ', u.local_account, ': ', u.local_account_name,
        '. Booking texts: ', ARRAY_JOIN(SLICE(COLLECT_SET(j.description), 1, 5), '; ')
      ) AS context
    FROM kestrel.gold.unmapped_accounts u
    JOIN kestrel.silver.journal_eur j
      ON j.entity = u.entity AND j.local_account = u.local_account
    GROUP BY ALL
  ),
  classified AS (
    SELECT *,
      ai_classify(
        context,
        '{
          "4000": "Subscription revenue: recurring customer subscriptions",
          "4100": "Transaction revenue: usage or per-transaction fees from customers",
          "5000": "Hosting and third-party fees: infrastructure and services resold or consumed to deliver the product",
          "5100": "Payment processing: bank, card and merchant fees",
          "6000": "Salaries: gross wages and salaries",
          "6100": "Social security: employer social charges and contributions",
          "6500": "Paid media: advertising, online campaigns",
          "6600": "Events: trade fairs, conferences, exhibitions",
          "7000": "Software licences: licensed software and SaaS seats",
          "7100": "Cloud tooling: cloud services, security and IT services bought as a service",
          "7500": "Rent and facilities: office rent, building costs",
          "7800": "Travel: travel and accommodation",
          "7900": "Legal and audit: legal, advisory, audit and accounting fees"
        }',
        MAP('version', '2.0',
            'instructions', 'Map a local general ledger account of a European SaaS company to its group chart of accounts. Account names may be in German, French, Spanish, Romanian or Dutch.')
      ):response[0]::STRING AS suggested_group_account
    FROM candidates
  )
  SELECT c.*, g.group_account_name AS suggested_group_account_name
  FROM classified c
  LEFT JOIN kestrel.silver.group_accounts g ON g.group_account = c.suggested_group_account
) AS n
ON s.local_chart = n.local_chart AND s.local_account = n.local_account AND s.status = 'pending_review'
WHEN MATCHED THEN UPDATE SET
  amount_eur = n.amount_eur, context = n.context,
  suggested_group_account = n.suggested_group_account,
  suggested_group_account_name = n.suggested_group_account_name,
  suggested_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
  entity, local_chart, local_account, local_account_name, amount_eur, context,
  suggested_group_account, suggested_group_account_name, status, suggested_at
) VALUES (
  n.entity, n.local_chart, n.local_account, n.local_account_name, n.amount_eur, n.context,
  n.suggested_group_account, n.suggested_group_account_name, 'pending_review', current_timestamp()
);

SELECT local_chart, local_account, local_account_name, amount_eur,
       suggested_group_account, suggested_group_account_name, status
FROM kestrel.governance.mapping_suggestions
ORDER BY suggested_at DESC;
