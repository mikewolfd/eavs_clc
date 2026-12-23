-- Share of each state-year's registered voters in jurisdictions that have no county.
SELECT "Year", state,
       CASE WHEN sum(w) > 0 THEN sum(CASE WHEN county IS NULL THEN w ELSE 0.0 END) / sum(w)
            ELSE CAST(count(*) FILTER (WHERE county IS NULL) AS DOUBLE) / CAST(count(*) AS DOUBLE) END AS dropped_share
FROM (SELECT "Year", state, county, weight(regist_tot) AS w FROM jurisdictions) r
GROUP BY "Year", state
