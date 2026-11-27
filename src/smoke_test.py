# Databricks notebook source
user = spark.sql("SELECT current_user()").first()[0]
print(f"Smoke test OK. Running as: {user}")