-- One row per office and rate: the two counts behind it. `since` is the first year of the question.
-- A share can't be over 1. A ratio can.
SELECT "Year", "State_Abbr", county_fips_2022, regist_tot, turnout_tot,
       pair['topic'] AS topic, pair['rate'] AS rate, pair['part'] AS part, pair['whole'] AS whole,
       pair['is_ratio'] AS is_ratio
FROM (
  SELECT *, unnest(make_array(
    named_struct('topic', 'mail', 'rate', 'returned', 'part', mail_ret, 'whole', mail_trans_tot, 'since', 0, 'is_ratio', false),
    named_struct('topic', 'mail', 'rate', 'rejected', 'part', mail_rej_tot, 'whole', mail_ret, 'since', 0, 'is_ratio', false),
    named_struct('topic', 'mail', 'rate', 'cure_success', 'part', mail_cure_count, 'whole', mail_cure_tot, 'since', 0, 'is_ratio', false),
    named_struct('topic', 'mail', 'rate', 'cure_rejection', 'part', mail_cure_rej, 'whole', mail_cure_tot, 'since', 2024, 'is_ratio', false),
    named_struct('topic', 'mail', 'rate', 'cured', 'part', mail_cure_count, 'whole', mail_ret, 'since', 2022, 'is_ratio', false),
    named_struct('topic', 'registration', 'rate', 'removed', 'part', remov_tot, 'whole', regist_tot, 'since', 0, 'is_ratio', false),
    named_struct('topic', 'registration', 'rate', 'removed_nonvoting', 'part', remov_novote, 'whole', regist_tot, 'since', 0, 'is_ratio', false),
    named_struct('topic', 'registration', 'rate', 'noticed', 'part', confnotc_tot, 'whole', regist_tot, 'since', 0, 'is_ratio', false),
    named_struct('topic', 'registration', 'rate', 'notice_unreturned', 'part', confnotc_unret, 'whole', confnotc_tot, 'since', 0, 'is_ratio', false),
    named_struct('topic', 'registration', 'rate', 'notice_undeliverable', 'part', confnotc_udeliv, 'whole', confnotc_tot, 'since', 0, 'is_ratio', false),
    named_struct('topic', 'registration', 'rate', 'notice_update', 'part', confnotc_update, 'whole', confnotc_tot, 'since', 2024, 'is_ratio', false),
    named_struct('topic', 'registration', 'rate', 'notice_nochange', 'part', confnotc_nochange, 'whole', confnotc_tot, 'since', 0, 'is_ratio', false),
    named_struct('topic', 'registration', 'rate', 'active', 'part', regist_actv, 'whole', regist_tot, 'since', 0, 'is_ratio', false),
    named_struct('topic', 'polling', 'rate', 'dropbox_returned', 'part', mail_ret_dropbox_tot, 'whole', mail_ret, 'since', 2022, 'is_ratio', false),
    named_struct('topic', 'polling', 'rate', 'new_pollworkers', 'part', pworker_new, 'whole', pworker_tot, 'since', 2022, 'is_ratio', false),
    named_struct('topic', 'polling', 'rate', 'dropboxes', 'part', dropbox_tot, 'whole', regist_tot, 'since', 2022, 'is_ratio', true)
  )) AS pair
  FROM county_rows
) r
WHERE "Year" >= pair['since'] AND NOT (registration_error AND pair['topic'] = 'registration')
