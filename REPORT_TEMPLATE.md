# Midterm Report

**Student Name:** Sirapob Yongmarnwong
**Student ID:** 660610801
**Date:** 28 Mar 2026

---

## Part 1: Data Exploration Answers

> How many total transactions are there?

72,586,000

> How many unique family members, merchants, and categories?

4 family members, 48 merchants, 18 categories

> How many rows have null or empty `amount` values?

1,450,421

> What is the date range of the transactions?

2010-01-01 to 2025-12-31

---

## Part 4: Join Analysis

> What join type did you use for enriching transactions, and why?
i used a left join because i wanted to keep all transaction records even if merchant_id value is not same with the row of the merchants table.


> How many transactions have no matching merchant in the merchants table?

212,089

> What would happen if you used an inner join instead?

transaction without matching merchant record will be dropped

---

## Part 5: Analytics Insights

> Look at the average transaction amount per year table. Do you notice a trend? Calculate the approximate year-over-year percentage change. What might explain this?

+----+------------------+------------------+------------------+
|year|avg_amount        |prev_avg          |yoy_change_pct    |
+----+------------------+------------------+------------------+
|2016|55.982521244951755|NULL              |NULL              |
|2017|57.11752221721342 |55.982521244951755|2.0274202501446177|
|2018|58.33021620698671 |57.11752221721342 |2.1231558070070213|
|2019|59.46755453944663 |58.33021620698671 |1.9498270474843364|
|2020|60.58627702195049 |59.46755453944663 |1.8812316920847536|
|2021|61.8715038857499  |60.58627702195049 |2.1213167848781604|
|2022|63.08090033879223 |61.8715038857499  |1.9546905717300271|
|2023|64.412011563428   |63.08090033879223 |2.1101652282809638|
|2024|65.54140422011058 |64.412011563428   |1.7533882722641632|
|2025|66.94052935095615 |65.54140422011058 |2.1347194914329766|
+----+------------------+------------------+------------------+

Yes, I notice a clear upward trend. The average transaction amount increases every year from 55.98 in 2016 to 66.94 in 2025, and the year-over-year increase stays fairly consistent at around 1.75 to 2.13 percent. I calculated the percentage change using the formula

YoY Change (%) = (urrent Year AVg - Prev Year Avg)/ Prev Year Avg x 100

The trend is fairly steady, so it most likely reflects a combination of inflation, higher costs of goods and services, and a gradual increase in higher-value purchases over time.

> Which category has the highest total spending? Which has grown the fastest over 10 years?

The category with the highest total spending is Groceries, with total spending of about 818.3 million. However, the fastest-growing category over the 2016 to 2025 period is Electronics, with growth of about 20.15 percent. This shows that the biggest category overall is not necessarily the same as the fastest-growing category.

> Compare spending between family members. Who spends the most? On what?

MEM01 spends the most overall, with total spending of about 1.956 billion. MEM01’s top spending category is Groceries.

> What percentage of transactions fall in each spending tier? Has this distribution changed over the years?

The largest share of transactions falls in the small tier at 49.53 percent, followed by medium at 31.31 percent, micro at 14.00 percent, and large at 5.16 percent. Yes, the distribution has changed over the years. From 2016 to 2025, micro and small transactions decreased, while medium and large transactions increased. This suggests that the household is gradually making fewer very small purchases and relatively more medium and large purchases over time.
---

## Section A: Data Architecture Questions

_The family has some questions about how the system works._

### Q1. Merchant Name Change

> "We just found out one of the merchants changed their name last year. Where in the pipeline do we update this, and what layers need to be reprocessed?"

We should update the merchant name in the merchants lookup table, because that is the layer where merchant reference information is stored. After that, I would rerun the enrichment step so the updated merchant name appears in the enriched transactions table. I would also rebuild any downstream analytics that depend on merchant names, such as top merchants by year.

---

### Q2. New Family Member

> "Our daughter started college and has her own credit card now. How do we add a new family member to the system without breaking existing data?"

A new family member can be added by simply allowing a new member_id to appear in future transaction records. This will not break the existing data because the schema already includes member_id. The old records remain unchanged, while the new records will automatically be included in future analytics.

---

### Q3. Average Monthly Grocery Spending

> "We want to know our average monthly grocery spending. Walk us through exactly which transformations and joins produce this number."

First, the raw transactions are loaded and cleaned using filter_valid_transactions() so invalid rows such as null amounts and out-of-range dates are removed. Then the staged transactions are enriched with the categories and merchants lookup tables using enrich_with_lookups(). After that, the rows where category_name is Groceries are grouped by year_month and summed into monthly grocery totals. Finally, those monthly totals are averaged, which gives an average monthly grocery spending of about 6,819,308.86.

---

### Q4. Duplicate Transactions

> "Last month's bank export had 500 duplicate transactions. How does your pipeline handle this? If it doesn't yet, what would you add?"

To handle this properly, I would add a deduplication step in the staged layer before the analytics tables are built. The best approach would be to remove duplicates using transaction_id if it is truly unique, or use a composite key such as date, member, merchant, item name, and amount if needed.

---

### Q5. Data Backup & Recovery

> "We're worried about losing our data. What's your backup strategy? What's the most data we could lose if something crashes?"

_Hint: Think about RPO (Recovery Point Objective) and RTO (Recovery Time Objective)._

My backup strategy would keep both the original CSV files and the generated Parquet outputs for the raw, staged, and analytics layers. If the pipeline crashes, I can either restore the saved outputs or rerun the ETL process from the raw data. My Recovery Point Objective would be around one monthly batch, meaning the worst-case loss would most likely be the latest unbacked-up load.

---

## Section B: Engineering Questions

_The family's developer friend has some technical questions._

### Q6. CI/CD Pipeline

> "If we set up CI/CD for this project, what would the pipeline look like? What gets tested automatically, and what triggers the tests?"

If I implement a CI/CD pipeline for this project, it would be executed for every push and pull request to the main branch of the codebase. The CI stage would be used to install the required dependencies and execute automated tests for the PySpark transformations and validations. Once the tests are successful, the latest code can be deployed for production. This would prevent logic errors and make the monthly production pipeline more reliable.
---

### Q7. Monthly Automation with Orchestration

> "We want this pipeline to run automatically every month when the bank exports new transactions. How would you set this up? Draw the DAG."

I would use an orchestrator like Airflow and schedule the pipeline to run once a month after the new bank export is available. The DAG would wait for the new CSV files, load the raw data, validate and stage the transactions, enrich the data with the lookup tables, build the analytics outputs, and perform the data quality checks before sending a success notification. It would make the process repeatable, easier to monitor, and reduce the need for manual work. It would also make it easier to debug the process in case of a failure since each step would be logged separately.

_Draw your DAG below (text-based diagram):_

```
Example format:
┌──────────┐     ┌──────────┐     ┌──────────┐
│  Task 1  │ ──▶ │  Task 2  │ ──▶ │  Task 3  │
└──────────┘     └──────────┘     └──────────┘

Your DAG:

┌────────────────────┐
│ wait_for_new_csvs  │
└─────────┬──────────┘
          ▼
┌────────────────────┐
│ load_raw_to_parquet│
└─────────┬──────────┘
          ▼
┌────────────────────┐
│ validate_stage_txn │
└─────────┬──────────┘
          ▼
┌────────────────────┐
│ enrich_with_lookup │
└─────────┬──────────┘
          ▼
┌────────────────────┐
│ build_analytics    │
└─────────┬──────────┘
          ▼
┌────────────────────┐
│ run_dq_checks      │
└─────────┬──────────┘
          ▼
┌────────────────────┐
│ notify_success     │
└────────────────────┘


```

---

## Section C: Analytics Insights

_The family wants your professional opinion._

### Q8. Price Trend Analysis

> "We looked at your yearly average transaction table and prices seem to go up. Can you calculate the exact rate? Is it consistent across all categories?"

YoY Change =( Cur Year Avg - Prev Year Avg )/ Prev Year Avg x 100

The exact figures for the percentage change per annum are as follows: 2.03 percent in 2017, 2.12 percent in 2018, 1.95 percent in 2019, 1.88 percent in 2020, 2.12 percent in 2021, 1.95 percent in 2022, 2.11 percent in 2023, 1.75 percent in 2024, and 2.13 percent in 2025. This indicates a general rise in the average transactional values over time. Moreover, the values are also similar across categories since the percentage change for each of the categories from 2016 to 2025 is within a small range of 18-20 percent, except for Electronics, which is the fastest-growing category. This indicates a general rise in prices or spending and not a rise in a specific category only.

---

### Q9. Spending Recommendations

> "Based on your summary tables, give us 3 actionable recommendations for how we can reduce spending next year."

1. _Recommendation 1:_ Reduce spending on Groceries first, as it is the largest spending category by a wide margin.
2. _Recommendation 2:_ Pay closer attention to MEM01 and MEM02, as they have the highest total spending for the household.
3. _Recommendation 3:_ Tighten control over small and medium transactions, as they represent more than 80 percent of total transactions.

---

### Q10. Needs vs Wants

> "Which spending categories are 'needs' vs 'wants'? What percentage of our total spending goes to each?"

 The results of the grouped data indicate that the largest percentage, 49.77 percent, is attributed to the needs category, followed by the wants category with 43.82 percent, and finally the savings category with 6.42 percent. 

=== NEEDS / WANTS / SAVINGS ===
+-----------+-------------------+-----------------+
|budget_type|total_spending     |percentage       |
+-----------+-------------------+-----------------+
|needs      |2.160425364359854E9|49.76664191429907|
|wants      |1.902196973492909E9|43.8182022818155 |
|savings    |2.784890597782593E8|6.41515580388545 |
+-----------+-------------------+-----------------+