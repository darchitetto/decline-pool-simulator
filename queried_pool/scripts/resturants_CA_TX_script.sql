
--11468210
Select count(*)
FROM parquet_scan("/Users/darchitetto/Documents/Matrexia/data-loader/data/merged_ppp_data.parquet")


--CA, TX Resturants Hard
CREATE TABLE HARD AS
SELECT *
FROM parquet_scan("/Users/darchitetto/Documents/Matrexia/data-loader/data/merged_ppp_data.parquet")
where 
naicscode = 722511 and
businesstype in ('Corporation', 'Limited  Liability Company(LLC)') and
nonprofit_indicator = 'N'and
borrower_state in ('TX', 'CA') and
InitialApprovalAmount between 50000 and 2000000

--29347
SELECT count(*), ((count(*) / 11468210) * 100) as percentage_of_pool  from HARD

SELECT 11468210 - count(*) as hard_rule_declined from HARD

SELECT ((11468210 - count(*)) / 11468210) * 100 as hard_rule_declined_percentage from HARD

--Add soft Rules
CREATE TABLE SOFT AS
SELECT *
FROM hard
WHERE
InitialApprovalAmount >= 500000 and
business_age = 'Existing or more than 2 years old' and
jobs_reported >= 5 and
forgiveness_ratio >= .6

--2110
SELECT count(*), ((count(*) / 11468210) * 100) as percentage_of_pool  from SOFT

SELECT 11468210 - count(*) as soft_rule_declined from SOFT

SELECT ((11468210 - count(*)) / 11468210) * 100 as rule_rule_declined_percentage from SOFT

-- Loan Set Size = 11,468,210
-- Passed Hard Rules = 29,347 (.256%)
-- Passed Hard + Soft Rules = 2,110 (.018%)
-- Declined Hard rules = 11,438,863 (99.744%)
-- Declined Hard + Soft rules = 11,466,100 (99.982%)
