
--10000
CREATE TABLE RANDOM AS
SELECT *
FROM parquet_scan("/Users/darchitetto/Documents/Matrexia/data-loader/data/merged_ppp_data.parquet")
ORDER BY RANDOM()
LIMIT 10000

select count(*) 
from RANDOM


--CA, TX Resturants Hard
CREATE TABLE HARD AS
SELECT *
FROM RANDOM
where 
naicscode = 722511 and
businesstype in ('Corporation', 'Limited  Liability Company(LLC)') and
nonprofit_indicator = 'N'and
borrower_state in ('TX', 'CA') and
InitialApprovalAmount between 50000 and 2000000

select count(*)
from HARD

--27
SELECT count(*), ((count(*) / 10000) * 100) as percentage_of_pool  from HARD

SELECT 10000 - count(*) as hard_rule_declined from HARD

SELECT ((10000 - count(*)) / 10000) * 100 as hard_rule_declined_percentage from HARD

--Add soft Rules
CREATE TABLE SOFT AS
SELECT *
FROM hard
WHERE
InitialApprovalAmount >= 500000 and
business_age = 'Existing or more than 2 years old' and
jobs_reported >= 5 and
forgiveness_ratio >= .6

select count(*) from SOFT

--2110
SELECT count(*), ((count(*) / 11468210) * 100) as percentage_of_pool  from SOFT

SELECT 10000 - count(*) as soft_rule_declined from SOFT

SELECT ((10000 - count(*)) / 10000) * 100 as rule_rule_declined_percentage from SOFT

-- RANDOM Loan Set Size = 10,000
-- Passed Hard Rules = 27 (.27%)
-- Passed Hard + Soft Rules = 0 (0.0%)
-- Declined Hard rules = 9,973 (99.73%)
-- Declined Hard + Soft rules = 10,000 (100.0%)
