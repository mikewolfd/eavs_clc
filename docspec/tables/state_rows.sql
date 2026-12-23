-- Survey rows for adding up a state, without the numbers that would make its total wrong.
SELECT * REPLACE ({each number in timeseries: unless(regexp_like('$c', wrong_state), $c) AS $c}) FROM jurisdictions
