-- How often election offices' survey answers about paperless voting machines agree with Verified
-- Voting's records, by state.
WITH counted AS (
  SELECT "Year", "State_Abbr", count(*) AS eavs_jurisdictions,
         count(*) FILTER (WHERE verifier_has_standalone_paperless_dre) AS verifier_standalone_paperless_dre_count,
         count(*) FILTER (WHERE hybrid_only_paperless_dre) AS verifier_hybrid_paperless_dre_count,
         count(*) FILTER (WHERE dre_agreement_status = 'agree_paperless_dre') AS agree_paperless_dre,
         count(*) FILTER (WHERE dre_agreement_status = 'agree_no_paperless_dre') AS agree_no_paperless_dre,
         count(*) FILTER (WHERE dre_agreement_status = 'verifier_only_paperless_dre') AS verifier_only_paperless_dre,
         count(*) FILTER (WHERE dre_agreement_status = 'eavs_only_paperless_dre') AS eavs_only_paperless_dre,
         count(*) FILTER (WHERE dre_agreement_status = 'eavs_missing') AS eavs_missing,
         count(*) FILTER (WHERE dre_agreement_status = 'verifier_unmatched') AS verifier_unmatched
  FROM verified_voting_dre_audit_2024_jurisdiction
  GROUP BY "Year", "State_Abbr"
), totals AS (
  SELECT *, eavs_jurisdictions - verifier_unmatched AS matched_jurisdictions,
         eavs_jurisdictions - verifier_unmatched - eavs_missing AS comparable_jurisdictions,
         verifier_only_paperless_dre + eavs_only_paperless_dre AS discrepancy_count,
         agree_paperless_dre + eavs_only_paperless_dre AS survey_paperless
  FROM counted
)
SELECT *, CASE WHEN comparable_jurisdictions > 0 THEN survey_paperless END AS eavs_paperless_dre_count,
       proportion(agree_paperless_dre + agree_no_paperless_dre, comparable_jurisdictions) AS overall_agreement_rate,
       proportion(agree_paperless_dre, survey_paperless) AS eavs_positive_agreement_rate
FROM totals
