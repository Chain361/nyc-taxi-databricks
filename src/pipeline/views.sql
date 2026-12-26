CREATE VIEW trips_valid
COMMENT 'Good rows of trips_checked. Filters rows, not months: a month that failed in dq_month still shows here.'
AS SELECT * EXCEPT (reject_reason) FROM trips_checked WHERE reject_reason IS NULL;

CREATE VIEW trips_quarantine
COMMENT 'Rejected rows of trips_checked, with the rules they break.'
AS SELECT * FROM trips_checked WHERE reject_reason IS NOT NULL;
