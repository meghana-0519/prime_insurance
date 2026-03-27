# PrimeInsurance Hackathon Project

This repository contains the complete Databricks hackathon implementation for the **PrimeInsurance** use case.  
The project solves three major business problems:

- **Regulatory pressure** from inconsistent customer identity counts
- **Claims backlog** due to fragmented policy and customer history
- **Revenue leakage** from unsold cars aging unnoticed

The solution is organized across **Bronze, Silver, Gold, and GenAI** layers, along with supporting documentation, diagrams, and static reference data.


## Project Overview

The project follows a medallion-style architecture:

- **Bronze Layer**: raw ingestion from source files into Delta tables
- **Silver Layer**: data quality checks, harmonization, standardization, and quarantine handling
- **Gold Layer**: dimensional model, fact tables, and business marts
- **GenAI Layer**: DQ explanation, claims anomaly investigation, policy intelligence assistant, and executive business insights

The implementation is designed for Databricks and includes pipeline code, SQL modeling scripts, notebooks, and supporting documentation.



## Repository Structure


prime_insurance_1/
│
├── pipeline_transformations/
│   ├── bronze_ingestion.py
│   ├── standardized_customers.py
│   ├── standardized_claims.py
│   ├── standardized_policy.py
│   ├── standardized_sales.py
│   ├── standardized_cars.py
│   ├── dq_issues.sql
│   ├── dimensions.sql
│   ├── facts.sql
│   └── marts.sql
│
├── static data/
│   └── static_us_states_data
│
├── GenAI/
│   ├── 01_DQ_Insight_Engine_v1
│   ├── 01_DQ_Insight_Engine_v2
│   ├── 02_Claim_Anomaly
│   ├── 03_Policy_Intelligence_Assistant_RAG
│   └── 04_Executive_Business_Insights_v1
│
├── docs/
│   ├── Bronze_Findings.docx
│   ├── Silver_DQ_Rules_Documentation 1.docx
│   └── diagrams/
│       ├── Prime_insurance_galaxy_Schema.png
│       ├── primeinsurance_galaxy_schema.png
│       └── PrimeInsurance_Architecture_Diagram.drawio

Folder Details
pipeline_transformations/

Contains all core pipeline and modeling logic.

bronze_ingestion.py
Raw ingestion logic for Bronze tables.
standardized_customers.py
Silver transformations for customer standardization, ID harmonization, and enrichment.
standardized_claims.py
Silver transformations for claims cleanup, type casting, validation, and quarantine.
standardized_policy.py
Silver transformations for policy standardization, state mapping, coverage parsing, and validation.
standardized_sales.py
Silver transformations for sales cleanup, date parsing, state mapping, and deduplication.
standardized_cars.py
Silver transformations for car attribute extraction, validation, and parsing quality checks.
dq_issues.sql
SQL logic to build the centralized Silver data quality issue log.
dimensions.sql
Gold dimension creation scripts.
facts.sql
Gold fact table creation scripts.
marts.sql
Gold business marts and reporting aggregates.
static data/

Contains supporting reference data used during Silver standardization.

static_us_states_data
Static lookup notebook used to create and populate the US states reference table.
GenAI/

Contains the four GenAI use cases built on top of trusted Silver and Gold data.

01_DQ_Insight_Engine_v1
Initial version of the DQ explanation engine.
01_DQ_Insight_Engine_v2
Improved version of the DQ explanation engine.
02_Claim_Anomaly
Claims anomaly scoring and AI-generated investigation brief generation.
03_Policy_Intelligence_Assistant_RAG
Policy question-answering assistant using RAG and cited policy retrieval.
04_Executive_Business_Insights_v1
AI-generated executive summaries from aggregated Gold KPIs.
docs/

Contains supporting documentation and design artifacts.

Bronze_Findings.docx
Source data profiling and Bronze-stage issue documentation.
Silver_DQ_Rules_Documentation 1.docx
Documented Silver quality rules, triggers, consequences, and rationale.
docs/diagrams/

Contains architecture and schema visuals.

Prime_insurance_galaxy_Schema.png
primeinsurance_galaxy_schema.png
PrimeInsurance_Architecture_Diagram.drawio

These files provide visual documentation for the dimensional model and platform design.