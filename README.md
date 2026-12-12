# Warehouse & Supply-Chain Analytics on Microsoft Fabric

I built this project to answer a question that comes up in almost every warehouse: when a cycle count doesn't match the system, is inventory actually wrong?

Usually it isn't. The system number often comes from a snapshot taken at midnight, and the count happens hours later, after stock has been put away and picked. If you compare the two directly, you end up chasing problems that don't exist. This project pulls warehouse, shipping and ERP data together in Microsoft Fabric, reconciles inventory the right way, and shows the results in Power BI. It also includes a small assistant that answers questions in plain English.

All of the data is simulated. I generated it myself and added realistic problems on purpose, like changing file layouts, late shipment notices and duplicate records, because that's where real pipelines tend to break.

## What it does

- Loads three kinds of source data: WMS (receipts, picks, cycle counts, on-hand), EDI 856 shipment notices, and ERP data (items, on-hand, sales orders).
- Loads only new data on each run, and can be re-run safely without creating duplicates.
- Handles files that change shape over time: new columns, columns in a different order, and numbers that arrive as text.
- Deals with data that shows up late, such as a shipment notice that arrives days after the goods, or a product that appears before it's set up in the ERP.
- Compares cycle counts with system inventory, adjusting for stock that moved between the snapshot and the count.
- Flags the products that most need a recount and puts them in a review list.
- Reports dock-to-stock time, pick rate, order fill rate and inventory accuracy in Power BI.
- Uses row-level security, so each site manager only sees their own facility.
- Runs data-quality checks on every load and keeps a log of anything that went wrong.

## How it fits together

```
Source files (WMS, EDI, ERP)
        |
        v
Lakehouse: raw files and staging tables   (PySpark)
        |
        v
Warehouse: clean tables, star schema,
reconciliation and quality checks          (T-SQL)
        |
        v
Python scoring for exception products
        |
        v
Semantic model, Power BI report and the question assistant
```

A Fabric pipeline runs the whole flow every day. If any step fails, the error is written to a log table.

## The result I'm happiest with

Comparing counts to the midnight snapshot gave an inventory accuracy of about 77%. After adjusting for the stock that moved during the day, accuracy came out at about 92%. That 15-point gap was never missing inventory. It was just stock in motion. What's left after the adjustment is worth a person's time.

Other numbers from the 90-day simulation:

- Dock-to-stock averaged about 10 hours, with about 93% of receipts put away within a day.
- Pickers averaged about 41 order lines per hour.
- About 95% of order lines and 87% of orders shipped complete.
- About 170 products were flagged for review, 34 of them as high priority.

## The question assistant

Notebook 06 lets you ask things like "Which products need a recount at the Midwest site?" or "What was the pick rate by shift last month?" and get an answer, a small table, and the query used to get it.

Common questions are handled by built-in rules, so it works without any AI service. For open-ended questions you can connect a language model. It writes the query, the notebook checks it against the real tables and measures before running it, and if something fails it tries again. Every answer comes from the same semantic model as the report, so the numbers always match, and site-manager security still applies.

## What's in the repo

- `01_ingest_generate_and_stage.ipynb` creates the simulated data and loads it into staging tables.
- `02_warehouse_build.sql` builds the warehouse: tables, load procedures, reconciliation and quality checks.
- `03_exception_scoring.ipynb` scores the products that need attention.
- `04_deploy_model_and_pipeline.ipynb` creates the semantic model and the daily pipeline.
- `05_create_report.ipynb` creates the Power BI report.
- `06_nl_assistant.ipynb` is the question assistant.
- `semantic_model_reference.md` lists every measure and relationship in the model.
- `data_agent_setup.md` explains how to set up a Fabric Data Agent if you have paid capacity.
- `SETUP.md` has the full step-by-step setup.

## Running it yourself

You'll need a Microsoft Fabric workspace. The free trial is enough.

1. Create a lakehouse called `lh_supplychain` and a warehouse called `wh_supplychain` in the same workspace.
2. Import the notebooks.
3. Run notebook 01.
4. Open the warehouse, paste in `02_warehouse_build.sql`, and run it.
5. Run notebooks 04, 05 and 06.

SETUP.md covers every step in more detail, along with fixes for the most common problems.

## Tools I used

Microsoft Fabric (Lakehouse, Warehouse, Pipelines), PySpark, T-SQL, Python, Power BI, DAX and Semantic Link, plus an optional language model for the assistant.

## What I learned

Plan for failure from the start. Files will change, data will show up late, and records will be duplicated, so it's better to build for that on day one than to patch it later.

Getting the definition right matters as much as the code. The biggest improvement in this project came from changing how accuracy was measured, not from a faster query.

Good AI depends on good data. The assistant is only trustworthy because it sits on top of tables and measures that were already cleaned, tested and agreed on.

## About me

I'm Vedant Parekh, a data engineer with a master's in Computer Information Systems from the University of Houston–Clear Lake. I'm looking for roles in data engineering and AI engineering. If you'd like to talk about this project or an opportunity, I'd be glad to hear from you.

LinkedIn: add your profile link here
Email: vedantatmiya369@gmail.com
