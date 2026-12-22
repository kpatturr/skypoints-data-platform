SELECT
    r.txn_id,
    r.global_member_id AS member_id,
    r.txn_date,
    r.feed_date,
    r.partner,
    r.miles_redeemed,
    r.status AS redemption_status,

    m.member_name,
    m.country_code AS current_country,
    m.tier_code,

    CASE
        WHEN m.member_key IS NULL
            THEN 'UNMATCHED'
        ELSE 'MATCHED'
    END AS member_match_status

FROM silver.redemptions AS r

LEFT JOIN silver.members_current AS m

    ON r.global_member_id =
        m.global_member_id

ORDER BY r.txn_id;