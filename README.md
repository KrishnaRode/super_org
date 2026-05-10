# super_org — E-Commerce Marketplace Modernization Bundle

JarvisX test artifact bundle (mix complexity, 21 files).

Stack:
- Database: MySQL 8.0
- Code: Java 17 / Spring Boot 3
- Workflows: Talend Open Studio 7 (.item/.properties pairs as XML mapping)
- DDL: MySQL InnoDB schema with partitioning + JSON

Domain: marketplace — sellers, listings, orders, returns, payments,
inventory, ratings, search index sync.

Layout:
- sql/        MySQL queries (7) — easy / medium / complex incl. schema-driven
- code/       Java services (6)
- workflows/  Talend job XMLs (5)
- ddl/        MySQL CREATE TABLE / partition (2)
