-- SQL Script to Enable Change Tracking for AdventureWorks Tables
-- Required for Dsync CDC (Change Data Capture) synchronization
USE AdventureWorks;
GO

BEGIN
    -- 1. Enable Change Tracking at the Database Level
    IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_databases WHERE database_id = DB_ID())
    BEGIN
        ALTER DATABASE AdventureWorks
        SET CHANGE_TRACKING = ON
        (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON);
        PRINT 'Change Tracking enabled for database: ' + DB_NAME();
    END
    ELSE
    BEGIN
        PRINT 'Change Tracking is already enabled for database: ' + DB_NAME();
    END

    -- 2. Enable Change Tracking for each Table
    DECLARE @tables TABLE (SchemaName NVARCHAR(50), TableName NVARCHAR(100));
    INSERT INTO @tables (SchemaName, TableName) VALUES 
    -- CustomerOrders.customers tables
    ('Sales', 'Customer'),
    ('Person', 'Person'),
    ('Person', 'EmailAddress'),
    ('Person', 'BusinessEntityAddress'),
    -- CustomerOrders.orders tables
    ('Sales', 'SalesOrderHeader'),
    ('Sales', 'SalesOrderDetail'),
    ('Person', 'Address'),
    -- ProductReviews tables
    ('Production', 'Product'),
    ('Production', 'ProductSubcategory'),
    ('Production', 'ProductCategory'),
    ('Production', 'ProductReview'),
    -- ShoppingCarts tables
    ('Sales', 'ShoppingCartItem');

    DECLARE @SchemaName NVARCHAR(50);
    DECLARE @TableName NVARCHAR(100);
    DECLARE @FullTableName NVARCHAR(200);
    DECLARE table_cursor CURSOR FOR SELECT SchemaName, TableName FROM @tables;

    OPEN table_cursor;
    FETCH NEXT FROM table_cursor INTO @SchemaName, @TableName;

    WHILE @@FETCH_STATUS = 0
    BEGIN
        SET @FullTableName = @SchemaName + '.' + @TableName;
        
        -- Check if Change Tracking is already enabled for the table
        IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_tables WHERE object_id = OBJECT_ID(@FullTableName))
        BEGIN
            PRINT 'Enabling Change Tracking for table: ' + @FullTableName;
            DECLARE @sql NVARCHAR(MAX);
            SET @sql = 'ALTER TABLE ' + QUOTENAME(@SchemaName) + '.' + QUOTENAME(@TableName) + ' ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = ON)';
            EXEC sp_executesql @sql;
        END
        ELSE
        BEGIN
            PRINT 'Change Tracking is already enabled for table: ' + @FullTableName;
        END

        FETCH NEXT FROM table_cursor INTO @SchemaName, @TableName;
    END

    CLOSE table_cursor;
    DEALLOCATE table_cursor;

    PRINT '';
    PRINT 'Change Tracking setup complete for AdventureWorks.';
    PRINT 'Tables enabled: Sales.Customer, Person.Person, Person.EmailAddress,';
    PRINT '                Person.BusinessEntityAddress, Person.Address,';
    PRINT '                Sales.SalesOrderHeader, Sales.SalesOrderDetail,';
    PRINT '                Production.Product, Production.ProductSubcategory,';
    PRINT '                Production.ProductCategory, Production.ProductReview,';
    PRINT '                Sales.ShoppingCartItem';
END
GO
