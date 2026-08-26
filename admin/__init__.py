"""Configuration browser for the ETL framework.

A thin client over Airflow's own REST API -- no user table, no second config
store. You sign in with your Airflow credentials, writes go through Airflow's
API so its audit log attributes them to you, and roles are enforced by Airflow
(a viewer simply gets a 403 back).

What it adds over Admin -> Variables: a client/layer/dataset tree instead of flat
keys, Pydantic validation *before* a document is stored, template usage and
impact, a sandbox test button for transformation functions, and per-client run
dashboards joining Airflow's run history with the ETL's own audit rows.
"""
