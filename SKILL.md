---
name: dsync-sqlbatch-mapping
description: Generate SQLBatch dsync YAML configuration for mapping SQL database tables to NoSQL document structures. Use when user needs to create dsync config for SQL Server, DB2, or PostgreSQL to CosmosDB/MongoDB sync with CDC support.
---

# SQLBatch Dsync Mapping Config Generator

Generate a dsync SQLBatch YAML configuration file that maps relational SQL tables to NoSQL document structures with support for initial sync and CDC (Change Data Capture).

## Required Inputs

Before generating the config, gather:

1. **Database Type**: `sqlserver`, `db2`, or `postgres`
2. **Connection String**: Server, port, database, credentials
3. **Source Schema**: SQL DDL or table structure (columns, types, primary keys, foreign keys)
4. **Target Document Model**: Description of desired NoSQL structure including:
   - Container/collection names
   - Document types within each container
   - Partition key strategy
   - Which related data to embed vs reference

## Config Structure

```yaml
driver: sqlserver  # or db2, postgres
connectionstring: sqlserver://user:password@host:port?database=DbName
mappings:
  - namespace: ContainerName.documentType  # Unique per mapping
    countquery: "SELECT COUNT(1) FROM Table"
    partitionquery: "SELECT 'prefix_' + CAST(ID AS VARCHAR) AS ID FROM Table TABLESAMPLE (1 PERCENT)"
    query: |
      SELECT 
          'prefix_' + CAST(t.ID AS VARCHAR) AS ID,
          'prefix_' + CAST(t.ID AS VARCHAR) AS partitionKey,
          'doctype' AS type,
          t.Column1 AS field1,
          (SELECT ... FOR JSON PATH) AS embeddedArray
      FROM Table t
    limit: 500
    cols: ["ID"]  # MUST be uppercase
    decodejson: ["embeddedArray"]  # List embedded JSON fields
    changes:
      - query: "SELECT ... FROM CHANGETABLE(CHANGES Table, @p1) AS CT ..."
        initialcursorquery: "SELECT CHANGE_TRACKING_CURRENT_VERSION()"
```

## Critical Rules

### 1. Column Naming
- **ALWAYS use uppercase `ID`** in query aliases and `cols` array
- Example: `CAST(t.TableID AS VARCHAR) AS ID` with `cols: ["ID"]`

### 2. Namespace Naming for Multi-Document Containers
- When multiple document types share a container, use `Container.doctype` format
- Example: `CustomerOrders.customers`, `CustomerOrders.orders`

### 3. Money/Decimal Type Handling
- SQL Server `money` type gets base64 encoded - **CAST to FLOAT**
- Example: `CAST(t.Price AS FLOAT) AS price`

### 4. Embedded JSON
- Use `FOR JSON PATH` for arrays, `FOR JSON PATH, WITHOUT_ARRAY_WRAPPER` for objects
- List all embedded JSON fields in `decodejson` array

### 5. Change Tracking Queries
- Primary table: Use `CT.SYS_CHANGE_OPERATION` directly
- Related tables: Use `'U' AS SYS_CHANGE_OPERATION` (always treat as update)
- **ALWAYS add `WHERE ... IS NOT NULL`** for joins that may not match:
  ```sql
  SELECT 'prefix_' + CAST(t.ID AS VARCHAR) AS ID, 'U' AS SYS_CHANGE_OPERATION, 
         CHANGE_TRACKING_CURRENT_VERSION() 
  FROM CHANGETABLE(CHANGES RelatedTable, @p1) AS CT 
  JOIN MainTable t ON t.RelatedID = CT.RelatedID 
  WHERE t.ID IS NOT NULL  -- Prevents null ID errors
  ```

### 6. Change Tracking Primary Keys
- Join on the **primary key** of the tracked table, not foreign keys
- Example for ProductReview (PK: ProductReviewID, FK: ProductID):
  ```sql
  -- CORRECT: Join on ProductReviewID
  JOIN Production.ProductReview prv ON prv.ProductReviewID = CT.ProductReviewID
  
  -- WRONG: CT doesn't have ProductID
  JOIN Production.Product pr ON pr.ProductID = CT.ProductID
  ```

## Common Errors and Fixes

| Error | Cause | Fix |
|-------|-------|-----|
| `query column missing ID` | Lowercase `id` in query | Use `AS ID` (uppercase) |
| `string(null_type)` | Null ID from change query | Add `WHERE t.ID IS NOT NULL` |
| Base64 in numeric fields | SQL money/decimal type | `CAST(col AS FLOAT)` |
| `Change tracking not enabled` | Table not configured | Run enable-change-tracking.sql |
| `Invalid column name` in CDC | Wrong PK in CHANGETABLE join | Join on table's actual primary key |
| `connection refused` | Docker can't reach localhost | Use `host.docker.internal` |

---

# Database-Specific Patterns

## SQL Server

```yaml
driver: sqlserver
connectionstring: sqlserver://sa:password@host.docker.internal:1433?database=DbName
```

- JSON: `FOR JSON PATH`, `FOR JSON PATH, WITHOUT_ARRAY_WRAPPER`
- CDC: `CHANGETABLE(CHANGES TableName, @p1)` with `CHANGE_TRACKING_CURRENT_VERSION()`

## DB2

```yaml
driver: db2
connectionstring: db2://user:password@host:50000?database=DbName
```

- JSON: Use `LISTAGG` with manual JSON construction (no native JSON_ARRAYAGG)
- CDC: `ASNCDC.CDC_SCHEMA_TABLE` tables with `IBMSNAP_COMMITSEQ`

---

# Verification Checklist

## Pre-Generation
- [ ] Database schema available (DDL or table descriptions)
- [ ] Target document model defined (containers, document types, partition keys)
- [ ] Embedding strategy decided (which related data to embed vs reference)
- [ ] Connection string ready (use `host.docker.internal` for Docker)

## Config Generation
- [ ] Uppercase ID in all `AS ID` aliases and `cols: ["ID"]`
- [ ] Unique namespaces (multi-document containers use `Container.doctype`)
- [ ] Money types handled with `CAST(... AS FLOAT)`
- [ ] All embedded JSON fields in `decodejson` array
- [ ] Change queries complete (one per table affecting the document)
- [ ] Null guards added (`WHERE ... IS NOT NULL` on change query joins)
- [ ] Correct PK joins (change queries join on tracked table's actual PK)

## Testing

### 1. Initial Sync Test (without CDC)
```bash
docker run --rm --entrypoint /simple \
  -v ./config.yaml:/cfg.yml \
  markadiom/dsynct-alx --log-level INFO \
  sync --skip-change-stream --dst-data-type DATA_TYPE_JSON_ID \
  --namespace "Namespace" \
  sqlbatch --config=cfg.yml /dev/null
```
- [ ] No errors in output
- [ ] JSON structure matches expected format
- [ ] No base64 encoded numeric values

### 2. Full Sync with CDC
```bash
docker run --rm --entrypoint /simple \
  -v ./config.yaml:/cfg.yml \
  markadiom/dsynct-alx --log-level INFO \
  sync --dst-data-type DATA_TYPE_JSON_ID \
  --namespace "Namespace" \
  sqlbatch --config=cfg.yml /dev/null
```
- [ ] Initial sync completes
- [ ] CDC phase starts
- [ ] No `string(null_type)` errors

### 3. CDC-Only Mode
```bash
docker run --rm --entrypoint /simple \
  -v ./config.yaml:/cfg.yml \
  markadiom/dsynct-alx --log-level INFO \
  sync --skip-initial-sync --dst-data-type DATA_TYPE_JSON_ID \
  --namespace "Namespace" \
  sqlbatch --config=cfg.yml /dev/null
```
- [ ] `write-updates` messages appear for changes

---

# Templates

## SQL Server - Single Table Mapping

```yaml
driver: sqlserver
connectionstring: sqlserver://{{USER}}:{{PASSWORD}}@host.docker.internal:1433?database={{DATABASE}}

mappings:
  - namespace: {{CONTAINER}}.{{DOCTYPE}}
    countquery: "SELECT COUNT(1) FROM {{SCHEMA}}.{{TABLE}}"
    partitionquery: "SELECT '{{PREFIX}}_' + CAST({{PK}} AS VARCHAR) AS ID FROM {{SCHEMA}}.{{TABLE}} TABLESAMPLE (1 PERCENT)"
    query: |
      SELECT 
          '{{PREFIX}}_' + CAST(t.{{PK}} AS VARCHAR) AS ID,
          '{{PREFIX}}_' + CAST(t.{{PK}} AS VARCHAR) AS partitionKey,
          '{{DOCTYPE}}' AS type,
          t.Column1 AS field1,
          CAST(t.MoneyColumn AS FLOAT) AS amount,
          t.ModifiedDate AS modifiedDate
      FROM {{SCHEMA}}.{{TABLE}} t
    limit: 500
    cols: ["ID"]
    changes:
      - query: "SELECT '{{PREFIX}}_' + CAST(t.{{PK}} AS VARCHAR) AS ID, CT.SYS_CHANGE_OPERATION, CHANGE_TRACKING_CURRENT_VERSION() FROM CHANGETABLE(CHANGES {{SCHEMA}}.{{TABLE}}, @p1) AS CT JOIN {{SCHEMA}}.{{TABLE}} t ON t.{{PK}} = CT.{{PK}}"
        initialcursorquery: "SELECT CHANGE_TRACKING_CURRENT_VERSION()"
```

## SQL Server - Multi-Table with Embedded JSON

```yaml
  - namespace: {{CONTAINER}}.{{DOCTYPE}}
    countquery: "SELECT COUNT(1) FROM {{SCHEMA}}.{{PARENT_TABLE}}"
    partitionquery: "SELECT '{{PREFIX}}_' + CAST({{PK}} AS VARCHAR) AS ID FROM {{SCHEMA}}.{{PARENT_TABLE}} TABLESAMPLE (1 PERCENT)"
    query: |
      SELECT 
          '{{PREFIX}}_' + CAST(p.{{PK}} AS VARCHAR) AS ID,
          '{{PREFIX}}_' + CAST(p.{{PK}} AS VARCHAR) AS partitionKey,
          '{{DOCTYPE}}' AS type,
          p.Name AS name,
          (SELECT 
              c.ChildID AS childId,
              c.Name AS name,
              c.Value AS value
           FROM {{SCHEMA}}.{{CHILD_TABLE}} c 
           WHERE c.{{FK}} = p.{{PK}}
           FOR JSON PATH) AS children,
          (SELECT 
              r.Field1 AS field1
           FROM {{SCHEMA}}.{{RELATED_TABLE}} r 
           WHERE r.{{FK}} = p.{{PK}}
           FOR JSON PATH, WITHOUT_ARRAY_WRAPPER) AS relatedObject,
          p.ModifiedDate AS modifiedDate
      FROM {{SCHEMA}}.{{PARENT_TABLE}} p
    limit: 500
    cols: ["ID"]
    decodejson: ["children", "relatedObject"]
    changes:
      - query: "SELECT '{{PREFIX}}_' + CAST(p.{{PK}} AS VARCHAR) AS ID, CT.SYS_CHANGE_OPERATION, CHANGE_TRACKING_CURRENT_VERSION() FROM CHANGETABLE(CHANGES {{SCHEMA}}.{{PARENT_TABLE}}, @p1) AS CT JOIN {{SCHEMA}}.{{PARENT_TABLE}} p ON p.{{PK}} = CT.{{PK}}"
        initialcursorquery: "SELECT CHANGE_TRACKING_CURRENT_VERSION()"
      - query: "SELECT '{{PREFIX}}_' + CAST(c.{{FK}} AS VARCHAR) AS ID, 'U' AS SYS_CHANGE_OPERATION, CHANGE_TRACKING_CURRENT_VERSION() FROM CHANGETABLE(CHANGES {{SCHEMA}}.{{CHILD_TABLE}}, @p1) AS CT JOIN {{SCHEMA}}.{{CHILD_TABLE}} c ON c.{{CHILD_PK}} = CT.{{CHILD_PK}} WHERE c.{{FK}} IS NOT NULL"
        initialcursorquery: "SELECT CHANGE_TRACKING_CURRENT_VERSION()"
```

## SQL Server - Aggregated Document (GROUP BY)

```yaml
  - namespace: {{CONTAINER}}
    countquery: "SELECT COUNT(DISTINCT {{GROUP_KEY}}) FROM {{SCHEMA}}.{{TABLE}}"
    partitionquery: "SELECT DISTINCT '{{PREFIX}}_' + {{GROUP_KEY}} AS ID FROM {{SCHEMA}}.{{TABLE}}"
    query: |
      SELECT 
          '{{PREFIX}}_' + t.{{GROUP_KEY}} AS ID,
          '{{PREFIX}}_' + t.{{GROUP_KEY}} AS partitionKey,
          '{{DOCTYPE}}' AS type,
          t.{{GROUP_KEY}} AS sessionId,
          (SELECT 
              i.ItemID AS itemId,
              p.Name AS productName,
              i.Quantity AS quantity
           FROM {{SCHEMA}}.{{TABLE}} i
           JOIN {{SCHEMA}}.Product p ON p.ProductID = i.ProductID
           WHERE i.{{GROUP_KEY}} = t.{{GROUP_KEY}}
           FOR JSON PATH) AS items,
          CAST((SELECT SUM(i.Quantity * p.ListPrice) 
           FROM {{SCHEMA}}.{{TABLE}} i 
           JOIN {{SCHEMA}}.Product p ON p.ProductID = i.ProductID 
           WHERE i.{{GROUP_KEY}} = t.{{GROUP_KEY}}) AS FLOAT) AS total,
          MIN(t.DateCreated) AS createdDate,
          MAX(t.ModifiedDate) AS modifiedDate
      FROM {{SCHEMA}}.{{TABLE}} t
      GROUP BY t.{{GROUP_KEY}}
    limit: 500
    cols: ["ID"]
    decodejson: ["items"]
    changes:
      - query: "SELECT '{{PREFIX}}_' + i.{{GROUP_KEY}} AS ID, CASE WHEN CT.SYS_CHANGE_OPERATION = 'D' THEN 'D' ELSE 'U' END AS SYS_CHANGE_OPERATION, CHANGE_TRACKING_CURRENT_VERSION() FROM CHANGETABLE(CHANGES {{SCHEMA}}.{{TABLE}}, @p1) AS CT LEFT JOIN {{SCHEMA}}.{{TABLE}} i ON i.{{ITEM_PK}} = CT.{{ITEM_PK}}"
        initialcursorquery: "SELECT CHANGE_TRACKING_CURRENT_VERSION()"
```

## DB2 - Multi-Table with Manual JSON

```yaml
driver: db2
connectionstring: db2://{{USER}}:{{PASSWORD}}@{{HOST}}:50000?database={{DATABASE}}

mappings:
  - namespace: {{NAMESPACE}}
    countquery: "SELECT COUNT(1) FROM {{SCHEMA}}.{{PARENT_TABLE}}"
    partitionquery: "SELECT CAST({{PK}} AS VARCHAR(50)) AS ID FROM {{SCHEMA}}.{{PARENT_TABLE}} FETCH FIRST 1000 ROWS ONLY"
    query: |
      SELECT 
          CAST(p.{{PK}} AS VARCHAR(50)) AS ID,
          p.Name AS "name",
          CAST(COALESCE('[' || (
            SELECT LISTAGG(
              '{' ||
              '"childId":"' || CAST(c.ChildID AS VARCHAR(20)) || '",' ||
              '"name":"' || REPLACE(c.Name, '"', '\"') || '"' ||
              '}', ','
            ) WITHIN GROUP (ORDER BY c.ChildID)
            FROM {{SCHEMA}}.{{CHILD_TABLE}} c 
            WHERE c.{{FK}} = p.{{PK}}
          ) || ']', '[]') AS VARCHAR(32000)) AS "children",
          p.ModifiedDate AS "modifiedDate"
      FROM {{SCHEMA}}.{{PARENT_TABLE}} p
    limit: 500
    cols: ["ID"]
    decodejson: ["children"]
    changes:
      - query: "SELECT CAST(p.{{PK}} AS VARCHAR(50)) AS ID, CASE WHEN cdc.IBMSNAP_OPERATION = 'D' THEN 'D' ELSE 'U' END AS SYS_CHANGE_OPERATION, cdc.IBMSNAP_COMMITSEQ FROM ASNCDC.CDC_{{SCHEMA}}_{{PARENT_TABLE}} cdc JOIN {{SCHEMA}}.{{PARENT_TABLE}} p ON p.{{PK}} = cdc.{{PK}} WHERE cdc.IBMSNAP_COMMITSEQ > ?"
        initialcursorquery: "SELECT MAX(SYNCHPOINT) FROM (SELECT CD_NEW_SYNCHPOINT AS SYNCHPOINT FROM ASNCDC.IBMSNAP_REGISTER UNION ALL SELECT SYNCHPOINT AS SYNCHPOINT FROM ASNCDC.IBMSNAP_REGISTER)"
```

---

# Enable Change Tracking (SQL Server)

```sql
USE {{DATABASE}};
GO

-- Enable database-level change tracking
IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_databases WHERE database_id = DB_ID())
BEGIN
    ALTER DATABASE {{DATABASE}}
    SET CHANGE_TRACKING = ON
    (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON);
END
GO

-- Enable table-level change tracking
ALTER TABLE {{SCHEMA}}.{{TABLE}} 
ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = ON);
GO

-- Verify
SELECT 
    SCHEMA_NAME(t.schema_id) AS SchemaName,
    t.name AS TableName,
    CASE WHEN ct.object_id IS NOT NULL THEN 'Enabled' ELSE 'Disabled' END AS ChangeTracking
FROM sys.tables t
LEFT JOIN sys.change_tracking_tables ct ON ct.object_id = t.object_id
WHERE t.is_ms_shipped = 0;
GO
```

---

# Docker Commands Reference

### Basic Sync Test
```bash
docker run --rm --entrypoint /simple \
  -v ./config.yaml:/cfg.yml \
  markadiom/dsynct-alx --log-level INFO \
  sync --skip-change-stream --dst-data-type DATA_TYPE_JSON_ID \
  --namespace "Namespace" \
  sqlbatch --config=cfg.yml /dev/null
```

### With Transform
```bash
docker run --rm --entrypoint /simple \
  -v ./dsync-transform.yml:/transform.yml \
  -v ./config.yaml:/cfg.yml \
  markadiom/dsynct-alx --log-level INFO \
  sync --transform --dst-data-type DATA_TYPE_JSON_ID \
  --namespace "Namespace" \
  sqlbatch --config=cfg.yml /dev/null --log-json dsync-transform://transform.yml
```

### With Web UI
```bash
docker run --rm --entrypoint /simple -p 8080:8080 \
  -v ./config.yaml:/cfg.yml \
  markadiom/dsynct-alx --log-level INFO --host-port 0.0.0.0:8080 \
  sync --dst-data-type DATA_TYPE_JSON_ID \
  --namespace "Namespace" \
  sqlbatch --config=cfg.yml /dev/null
# Access progress at http://localhost:8080
```

### Multiple Namespaces
```bash
docker run --rm --entrypoint /simple \
  -v ./config.yaml:/cfg.yml \
  markadiom/dsynct-alx --log-level INFO \
  sync --dst-data-type DATA_TYPE_JSON_ID \
  --namespace "Container.type1" \
  --namespace "Container.type2" \
  sqlbatch --config=cfg.yml /dev/null
```

---

# Working Example

See `dsync_nosql_adventureworks.yaml` in this directory for a complete working example demonstrating:
- Multi-document containers (`CustomerOrders.customers`, `CustomerOrders.orders`)
- Embedded JSON arrays and objects
- Money type handling with FLOAT casts
- Multi-table change tracking with null guards
- Aggregated documents with GROUP BY (ShoppingCarts)
- Denormalized fields from related tables

---

# Output

Generate the complete YAML config file with:
1. All namespace mappings
2. Proper query structure with embedded JSON
3. Change tracking queries for all related tables
4. Comments explaining partition key strategy
