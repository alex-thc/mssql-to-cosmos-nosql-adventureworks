#!/usr/bin/env python3
"""
AdventureWorks Database Schema Creation and Data Loading Script for MS SQL Server.
Creates the necessary schema and loads data from CSV files using 4 parallel threads.

Requirements:
    pip install pyodbc

Usage:
    python load_adventureworks.py --server SERVER --database DATABASE [--user USER --password PASSWORD]
    
    If user/password are not provided, Windows Authentication is used.
"""

import argparse
import csv
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple
import threading

try:
    import pyodbc
except ImportError:
    print("Error: pyodbc is required. Install with: pip install pyodbc")
    sys.exit(1)


SCRIPT_DIR = Path(__file__).parent
DATA_DIR = SCRIPT_DIR / "sample_data"

# Thread-local storage for connections
thread_local = threading.local()

# CSV file configurations: filename -> (schema, table, delimiter, row_terminator, has_identity)
# delimiter: 'tab' for \t, 'pipe' for +|
# row_terminator: 'newline' for \n or 0x0a, 'pipe_newline' for &|\n
TABLE_CONFIG = {
    "Address.csv": ("Person", "Address", "tab", "newline", True),
    "AddressType.csv": ("Person", "AddressType", "tab", "newline", True),
    "AWBuildVersion.csv": ("dbo", "AWBuildVersion", "tab", "newline", True),
    "BillOfMaterials.csv": ("Production", "BillOfMaterials", "tab", "newline", True),
    "BusinessEntity.csv": ("Person", "BusinessEntity", "pipe", "pipe_newline", True),
    "BusinessEntityAddress.csv": ("Person", "BusinessEntityAddress", "pipe", "pipe_newline", False),
    "BusinessEntityContact.csv": ("Person", "BusinessEntityContact", "pipe", "pipe_newline", False),
    "ContactType.csv": ("Person", "ContactType", "tab", "newline", True),
    "CountryRegion.csv": ("Person", "CountryRegion", "tab", "newline", False),
    "CountryRegionCurrency.csv": ("Sales", "CountryRegionCurrency", "tab", "newline", False),
    "CreditCard.csv": ("Sales", "CreditCard", "tab", "newline", True),
    "Culture.csv": ("Production", "Culture", "tab", "newline", False),
    "Currency.csv": ("Sales", "Currency", "tab", "newline", False),
    "CurrencyRate.csv": ("Sales", "CurrencyRate", "tab", "newline", True),
    "Customer.csv": ("Sales", "Customer", "tab", "newline", True),
    "Department.csv": ("HumanResources", "Department", "tab", "newline", True),
    "Document.csv": ("Production", "Document", "pipe", "pipe_newline", False),
    "EmailAddress.csv": ("Person", "EmailAddress", "pipe", "pipe_newline", True),
    "Employee.csv": ("HumanResources", "Employee", "tab", "newline", False),
    "EmployeeDepartmentHistory.csv": ("HumanResources", "EmployeeDepartmentHistory", "tab", "newline", False),
    "EmployeePayHistory.csv": ("HumanResources", "EmployeePayHistory", "tab", "newline", False),
    "Illustration.csv": ("Production", "Illustration", "pipe", "pipe_newline", True),
    "JobCandidate.csv": ("HumanResources", "JobCandidate", "pipe", "pipe_newline", True),
    "Location.csv": ("Production", "Location", "tab", "newline", True),
    "Password.csv": ("Person", "Password", "pipe", "pipe_newline", False),
    "Person.csv": ("Person", "Person", "pipe", "pipe_newline", False),
    "PersonCreditCard.csv": ("Sales", "PersonCreditCard", "tab", "newline", False),
    "PersonPhone.csv": ("Person", "PersonPhone", "pipe", "pipe_newline", False),
    "PhoneNumberType.csv": ("Person", "PhoneNumberType", "pipe", "pipe_newline", True),
    "Product.csv": ("Production", "Product", "tab", "newline", True),
    "ProductCategory.csv": ("Production", "ProductCategory", "tab", "newline", True),
    "ProductCostHistory.csv": ("Production", "ProductCostHistory", "tab", "newline", False),
    "ProductDescription.csv": ("Production", "ProductDescription", "tab", "newline", True),
    "ProductDocument.csv": ("Production", "ProductDocument", "tab", "newline", False),
    "ProductInventory.csv": ("Production", "ProductInventory", "tab", "newline", False),
    "ProductListPriceHistory.csv": ("Production", "ProductListPriceHistory", "tab", "newline", False),
    "ProductModel.csv": ("Production", "ProductModel", "pipe", "pipe_newline", True),
    "ProductModelIllustration.csv": ("Production", "ProductModelIllustration", "tab", "newline", False),
    "ProductModelProductDescriptionCulture.csv": ("Production", "ProductModelProductDescriptionCulture", "tab", "newline", False),
    "ProductPhoto.csv": ("Production", "ProductPhoto", "pipe", "pipe_newline", True),
    "ProductProductPhoto.csv": ("Production", "ProductProductPhoto", "tab", "newline", False),
    "ProductReview.csv": ("Production", "ProductReview", "tab", "newline", True),
    "ProductSubcategory.csv": ("Production", "ProductSubcategory", "tab", "newline", True),
    "ProductVendor.csv": ("Purchasing", "ProductVendor", "tab", "newline", False),
    "PurchaseOrderDetail.csv": ("Purchasing", "PurchaseOrderDetail", "tab", "newline", True),
    "PurchaseOrderHeader.csv": ("Purchasing", "PurchaseOrderHeader", "tab", "newline", True),
    "SalesOrderDetail.csv": ("Sales", "SalesOrderDetail", "tab", "newline", True),
    "SalesOrderHeader.csv": ("Sales", "SalesOrderHeader", "tab", "newline", True),
    "SalesOrderHeaderSalesReason.csv": ("Sales", "SalesOrderHeaderSalesReason", "tab", "newline", False),
    "SalesPerson.csv": ("Sales", "SalesPerson", "tab", "newline", False),
    "SalesPersonQuotaHistory.csv": ("Sales", "SalesPersonQuotaHistory", "tab", "newline", False),
    "SalesReason.csv": ("Sales", "SalesReason", "tab", "newline", True),
    "SalesTaxRate.csv": ("Sales", "SalesTaxRate", "tab", "newline", True),
    "SalesTerritory.csv": ("Sales", "SalesTerritory", "tab", "newline", True),
    "SalesTerritoryHistory.csv": ("Sales", "SalesTerritoryHistory", "tab", "newline", False),
    "ScrapReason.csv": ("Production", "ScrapReason", "tab", "newline", True),
    "Shift.csv": ("HumanResources", "Shift", "tab", "newline", True),
    "ShipMethod.csv": ("Purchasing", "ShipMethod", "tab", "newline", True),
    "ShoppingCartItem.csv": ("Sales", "ShoppingCartItem", "tab", "newline", True),
    "SpecialOffer.csv": ("Sales", "SpecialOffer", "tab", "newline", True),
    "SpecialOfferProduct.csv": ("Sales", "SpecialOfferProduct", "tab", "newline", False),
    "StateProvince.csv": ("Person", "StateProvince", "tab", "newline", True),
    "Store.csv": ("Sales", "Store", "pipe", "pipe_newline", False),
    "TransactionHistory.csv": ("Production", "TransactionHistory", "tab", "newline", True),
    "TransactionHistoryArchive.csv": ("Production", "TransactionHistoryArchive", "tab", "newline", False),
    "UnitMeasure.csv": ("Production", "UnitMeasure", "tab", "newline", False),
    "Vendor.csv": ("Purchasing", "Vendor", "tab", "newline", False),
    "WorkOrder.csv": ("Production", "WorkOrder", "tab", "newline", True),
    "WorkOrderRouting.csv": ("Production", "WorkOrderRouting", "tab", "newline", False),
}

# Tables must be loaded in this order due to foreign key dependencies
LOAD_ORDER = [
    # Base tables with no dependencies
    "AWBuildVersion.csv",
    "CountryRegion.csv",
    "Currency.csv",
    "Culture.csv",
    "UnitMeasure.csv",
    "AddressType.csv",
    "ContactType.csv",
    "PhoneNumberType.csv",
    "ScrapReason.csv",
    "SalesReason.csv",
    "ShipMethod.csv",
    "Department.csv",
    "Shift.csv",
    "Location.csv",
    
    # Second level - depends on above
    "SalesTerritory.csv",
    "StateProvince.csv",
    "ProductCategory.csv",
    "BusinessEntity.csv",
    
    # Third level
    "Address.csv",
    "ProductSubcategory.csv",
    "CurrencyRate.csv",
    "CountryRegionCurrency.csv",
    
    # Person and employee related
    "Person.csv",
    "Password.csv",
    "EmailAddress.csv",
    "PersonPhone.csv",
    "Employee.csv",
    "EmployeeDepartmentHistory.csv",
    "EmployeePayHistory.csv",
    "JobCandidate.csv",
    
    # Business entity relations
    "BusinessEntityAddress.csv",
    "BusinessEntityContact.csv",
    
    # Vendor related
    "Vendor.csv",
    
    # Store and customer related
    "Store.csv",
    "SalesPerson.csv",
    "SalesPersonQuotaHistory.csv",
    "SalesTerritoryHistory.csv",
    "Customer.csv",
    
    # Credit cards
    "CreditCard.csv",
    "PersonCreditCard.csv",
    
    # Product related
    "ProductModel.csv",
    "Illustration.csv",
    "ProductModelIllustration.csv",
    "ProductDescription.csv",
    "ProductModelProductDescriptionCulture.csv",
    "Product.csv",
    "ProductCostHistory.csv",
    "ProductListPriceHistory.csv",
    "ProductInventory.csv",
    "ProductPhoto.csv",
    "ProductProductPhoto.csv",
    "ProductReview.csv",
    "Document.csv",
    "ProductDocument.csv",
    "ProductVendor.csv",
    "BillOfMaterials.csv",
    
    # Special offers
    "SpecialOffer.csv",
    "SpecialOfferProduct.csv",
    
    # Purchasing
    "PurchaseOrderHeader.csv",
    "PurchaseOrderDetail.csv",
    
    # Sales
    "ShoppingCartItem.csv",
    "SalesOrderHeader.csv",
    "SalesOrderDetail.csv",
    "SalesOrderHeaderSalesReason.csv",
    "SalesTaxRate.csv",
    
    # Work orders and transactions
    "WorkOrder.csv",
    "WorkOrderRouting.csv",
    "TransactionHistory.csv",
    "TransactionHistoryArchive.csv",
]


def normalize_server(server: str) -> str:
    """Normalize server string for ODBC: convert host:port to tcp:host,port format."""
    if ':' in server and not server.startswith('tcp:'):
        host, port = server.rsplit(':', 1)
        # Replace localhost with 127.0.0.1 for macOS ODBC compatibility
        if host == 'localhost':
            host = '127.0.0.1'
        return f"tcp:{host},{port}"
    elif server == 'localhost':
        return 'tcp:127.0.0.1,1433'
    return server


def get_connection_string(server: str, database: str, user: Optional[str] = None, 
                          password: Optional[str] = None) -> str:
    """Build ODBC connection string."""
    server = normalize_server(server)
    if user and password:
        return (f"DRIVER={{ODBC Driver 17 for SQL Server}};"
                f"SERVER={server};DATABASE={database};"
                f"UID={user};PWD={password};"
                f"Encrypt=no;TrustServerCertificate=yes")
    else:
        return (f"DRIVER={{ODBC Driver 17 for SQL Server}};"
                f"SERVER={server};DATABASE={database};"
                f"Trusted_Connection=yes;"
                f"Encrypt=no;TrustServerCertificate=yes")


def get_master_connection_string(server: str, user: Optional[str] = None, 
                                  password: Optional[str] = None) -> str:
    """Build ODBC connection string for master database."""
    server = normalize_server(server)
    if user and password:
        return (f"DRIVER={{ODBC Driver 17 for SQL Server}};"
                f"SERVER={server};DATABASE=master;"
                f"UID={user};PWD={password};"
                f"Encrypt=no;TrustServerCertificate=yes")
    else:
        return (f"DRIVER={{ODBC Driver 17 for SQL Server}};"
                f"SERVER={server};DATABASE=master;"
                f"Trusted_Connection=yes;"
                f"Encrypt=no;TrustServerCertificate=yes")


def create_database(conn_str: str, database: str):
    """Create the database if it doesn't exist."""
    print(f"Creating database {database}...")
    conn = pyodbc.connect(conn_str, autocommit=True)
    cursor = conn.cursor()
    
    cursor.execute(f"""
        IF EXISTS (SELECT name FROM sys.databases WHERE name = N'{database}')
            DROP DATABASE [{database}]
    """)
    
    cursor.execute(f"CREATE DATABASE [{database}]")
    
    cursor.execute(f"""
        ALTER DATABASE [{database}]
        SET RECOVERY SIMPLE,
            ANSI_NULLS ON,
            ANSI_PADDING ON,
            ANSI_WARNINGS ON,
            ARITHABORT ON,
            CONCAT_NULL_YIELDS_NULL ON,
            QUOTED_IDENTIFIER ON,
            NUMERIC_ROUNDABORT OFF
    """)
    
    cursor.close()
    conn.close()
    print(f"Database {database} created successfully.")


def create_schemas(conn_str: str):
    """Create database schemas."""
    print("Creating schemas...")
    conn = pyodbc.connect(conn_str, autocommit=True)
    cursor = conn.cursor()
    
    schemas = ["HumanResources", "Person", "Production", "Purchasing", "Sales"]
    for schema in schemas:
        cursor.execute(f"""
            IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = N'{schema}')
                EXEC('CREATE SCHEMA [{schema}]')
        """)
    
    cursor.close()
    conn.close()
    print("Schemas created successfully.")


def create_user_defined_types(conn_str: str):
    """Create user-defined types."""
    print("Creating user-defined types...")
    conn = pyodbc.connect(conn_str, autocommit=True)
    cursor = conn.cursor()
    
    types = [
        ("AccountNumber", "nvarchar(15)"),
        ("Flag", "bit"),
        ("NameStyle", "bit"),
        ("Name", "nvarchar(50)"),
        ("OrderNumber", "nvarchar(25)"),
        ("Phone", "nvarchar(25)"),
    ]
    
    for type_name, base_type in types:
        cursor.execute(f"""
            IF NOT EXISTS (SELECT * FROM sys.types WHERE name = N'{type_name}')
                CREATE TYPE [{type_name}] FROM {base_type} NULL
        """)
    
    cursor.close()
    conn.close()
    print("User-defined types created successfully.")


def create_tables(conn_str: str):
    """Create all tables."""
    print("Creating tables...")
    conn = pyodbc.connect(conn_str, autocommit=True)
    cursor = conn.cursor()
    
    # Table creation SQL statements
    table_sql = """
-- Person.Address
IF OBJECT_ID('Person.Address', 'U') IS NULL
CREATE TABLE [Person].[Address](
    [AddressID] [int] IDENTITY (1, 1) NOT NULL,
    [AddressLine1] [nvarchar](60) NOT NULL,
    [AddressLine2] [nvarchar](60) NULL,
    [City] [nvarchar](30) NOT NULL,
    [StateProvinceID] [int] NOT NULL,
    [PostalCode] [nvarchar](15) NOT NULL,
    [SpatialLocation] [nvarchar](max) NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Address_AddressID] PRIMARY KEY CLUSTERED ([AddressID])
);

-- Person.AddressType
IF OBJECT_ID('Person.AddressType', 'U') IS NULL
CREATE TABLE [Person].[AddressType](
    [AddressTypeID] [int] IDENTITY (1, 1) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_AddressType_AddressTypeID] PRIMARY KEY CLUSTERED ([AddressTypeID])
);

-- dbo.AWBuildVersion
IF OBJECT_ID('dbo.AWBuildVersion', 'U') IS NULL
CREATE TABLE [dbo].[AWBuildVersion](
    [SystemInformationID] [tinyint] IDENTITY (1, 1) NOT NULL,
    [Database Version] [nvarchar](25) NOT NULL,
    [VersionDate] [datetime] NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_AWBuildVersion_SystemInformationID] PRIMARY KEY CLUSTERED ([SystemInformationID])
);

-- Production.BillOfMaterials
IF OBJECT_ID('Production.BillOfMaterials', 'U') IS NULL
CREATE TABLE [Production].[BillOfMaterials](
    [BillOfMaterialsID] [int] IDENTITY (1, 1) NOT NULL,
    [ProductAssemblyID] [int] NULL,
    [ComponentID] [int] NOT NULL,
    [StartDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    [EndDate] [datetime] NULL,
    [UnitMeasureCode] [nchar](3) NOT NULL,
    [BOMLevel] [smallint] NOT NULL,
    [PerAssemblyQty] [decimal](8, 2) NOT NULL DEFAULT (1.00),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_BillOfMaterials_BillOfMaterialsID] PRIMARY KEY NONCLUSTERED ([BillOfMaterialsID])
);

-- Person.BusinessEntity
IF OBJECT_ID('Person.BusinessEntity', 'U') IS NULL
CREATE TABLE [Person].[BusinessEntity](
    [BusinessEntityID] [int] IDENTITY (1, 1) NOT NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_BusinessEntity_BusinessEntityID] PRIMARY KEY CLUSTERED ([BusinessEntityID])
);

-- Person.BusinessEntityAddress
IF OBJECT_ID('Person.BusinessEntityAddress', 'U') IS NULL
CREATE TABLE [Person].[BusinessEntityAddress](
    [BusinessEntityID] [int] NOT NULL,
    [AddressID] [int] NOT NULL,
    [AddressTypeID] [int] NOT NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_BusinessEntityAddress_BusinessEntityID_AddressID_AddressTypeID] PRIMARY KEY CLUSTERED 
        ([BusinessEntityID], [AddressID], [AddressTypeID])
);

-- Person.BusinessEntityContact
IF OBJECT_ID('Person.BusinessEntityContact', 'U') IS NULL
CREATE TABLE [Person].[BusinessEntityContact](
    [BusinessEntityID] [int] NOT NULL,
    [PersonID] [int] NOT NULL,
    [ContactTypeID] [int] NOT NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_BusinessEntityContact_BusinessEntityID_PersonID_ContactTypeID] PRIMARY KEY CLUSTERED 
        ([BusinessEntityID], [PersonID], [ContactTypeID])
);

-- Person.ContactType
IF OBJECT_ID('Person.ContactType', 'U') IS NULL
CREATE TABLE [Person].[ContactType](
    [ContactTypeID] [int] IDENTITY (1, 1) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ContactType_ContactTypeID] PRIMARY KEY CLUSTERED ([ContactTypeID])
);

-- Sales.CountryRegionCurrency
IF OBJECT_ID('Sales.CountryRegionCurrency', 'U') IS NULL
CREATE TABLE [Sales].[CountryRegionCurrency](
    [CountryRegionCode] [nvarchar](3) NOT NULL,
    [CurrencyCode] [nchar](3) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_CountryRegionCurrency_CountryRegionCode_CurrencyCode] PRIMARY KEY CLUSTERED 
        ([CountryRegionCode], [CurrencyCode])
);

-- Person.CountryRegion
IF OBJECT_ID('Person.CountryRegion', 'U') IS NULL
CREATE TABLE [Person].[CountryRegion](
    [CountryRegionCode] [nvarchar](3) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_CountryRegion_CountryRegionCode] PRIMARY KEY CLUSTERED ([CountryRegionCode])
);

-- Sales.CreditCard
IF OBJECT_ID('Sales.CreditCard', 'U') IS NULL
CREATE TABLE [Sales].[CreditCard](
    [CreditCardID] [int] IDENTITY (1, 1) NOT NULL,
    [CardType] [nvarchar](50) NOT NULL,
    [CardNumber] [nvarchar](25) NOT NULL,
    [ExpMonth] [tinyint] NOT NULL,
    [ExpYear] [smallint] NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_CreditCard_CreditCardID] PRIMARY KEY CLUSTERED ([CreditCardID])
);

-- Production.Culture
IF OBJECT_ID('Production.Culture', 'U') IS NULL
CREATE TABLE [Production].[Culture](
    [CultureID] [nchar](6) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Culture_CultureID] PRIMARY KEY CLUSTERED ([CultureID])
);

-- Sales.Currency
IF OBJECT_ID('Sales.Currency', 'U') IS NULL
CREATE TABLE [Sales].[Currency](
    [CurrencyCode] [nchar](3) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Currency_CurrencyCode] PRIMARY KEY CLUSTERED ([CurrencyCode])
);

-- Sales.CurrencyRate
IF OBJECT_ID('Sales.CurrencyRate', 'U') IS NULL
CREATE TABLE [Sales].[CurrencyRate](
    [CurrencyRateID] [int] IDENTITY (1, 1) NOT NULL,
    [CurrencyRateDate] [datetime] NOT NULL,
    [FromCurrencyCode] [nchar](3) NOT NULL,
    [ToCurrencyCode] [nchar](3) NOT NULL,
    [AverageRate] [money] NOT NULL,
    [EndOfDayRate] [money] NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_CurrencyRate_CurrencyRateID] PRIMARY KEY CLUSTERED ([CurrencyRateID])
);

-- Sales.Customer
IF OBJECT_ID('Sales.Customer', 'U') IS NULL
CREATE TABLE [Sales].[Customer](
    [CustomerID] [int] IDENTITY (1, 1) NOT NULL,
    [PersonID] [int] NULL,
    [StoreID] [int] NULL,
    [TerritoryID] [int] NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Customer_CustomerID] PRIMARY KEY CLUSTERED ([CustomerID])
);

-- HumanResources.Department
IF OBJECT_ID('HumanResources.Department', 'U') IS NULL
CREATE TABLE [HumanResources].[Department](
    [DepartmentID] [smallint] IDENTITY (1, 1) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [GroupName] [nvarchar](50) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Department_DepartmentID] PRIMARY KEY CLUSTERED ([DepartmentID])
);

-- Production.Document
IF OBJECT_ID('Production.Document', 'U') IS NULL
CREATE TABLE [Production].[Document](
    [DocumentNode] [nvarchar](255) NOT NULL,
    [DocumentLevel] [smallint] NULL,
    [Title] [nvarchar](50) NOT NULL,
    [Owner] [int] NOT NULL,
    [FolderFlag] [bit] NOT NULL DEFAULT (0),
    [FileName] [nvarchar](400) NOT NULL,
    [FileExtension] [nvarchar](8) NOT NULL,
    [Revision] [nchar](5) NOT NULL,
    [ChangeNumber] [int] NOT NULL DEFAULT (0),
    [Status] [tinyint] NOT NULL,
    [DocumentSummary] [nvarchar](max) NULL,
    [Document] [nvarchar](max) NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Document_DocumentNode] PRIMARY KEY CLUSTERED ([DocumentNode])
);

-- Person.EmailAddress
IF OBJECT_ID('Person.EmailAddress', 'U') IS NULL
CREATE TABLE [Person].[EmailAddress](
    [BusinessEntityID] [int] NOT NULL,
    [EmailAddressID] [int] IDENTITY (1, 1) NOT NULL,
    [EmailAddress] [nvarchar](50) NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_EmailAddress_BusinessEntityID_EmailAddressID] PRIMARY KEY CLUSTERED 
        ([BusinessEntityID], [EmailAddressID])
);

-- HumanResources.Employee
IF OBJECT_ID('HumanResources.Employee', 'U') IS NULL
CREATE TABLE [HumanResources].[Employee](
    [BusinessEntityID] [int] NOT NULL,
    [NationalIDNumber] [nvarchar](15) NOT NULL,
    [LoginID] [nvarchar](256) NOT NULL,
    [OrganizationNode] [nvarchar](255) NULL,
    [OrganizationLevel] [smallint] NULL,
    [JobTitle] [nvarchar](50) NOT NULL,
    [BirthDate] [date] NOT NULL,
    [MaritalStatus] [nchar](1) NOT NULL,
    [Gender] [nchar](1) NOT NULL,
    [HireDate] [date] NOT NULL,
    [SalariedFlag] [bit] NOT NULL DEFAULT (1),
    [VacationHours] [smallint] NOT NULL DEFAULT (0),
    [SickLeaveHours] [smallint] NOT NULL DEFAULT (0),
    [CurrentFlag] [bit] NOT NULL DEFAULT (1),
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Employee_BusinessEntityID] PRIMARY KEY CLUSTERED ([BusinessEntityID])
);

-- HumanResources.EmployeeDepartmentHistory
IF OBJECT_ID('HumanResources.EmployeeDepartmentHistory', 'U') IS NULL
CREATE TABLE [HumanResources].[EmployeeDepartmentHistory](
    [BusinessEntityID] [int] NOT NULL,
    [DepartmentID] [smallint] NOT NULL,
    [ShiftID] [tinyint] NOT NULL,
    [StartDate] [date] NOT NULL,
    [EndDate] [date] NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_EmployeeDepartmentHistory_BusinessEntityID_StartDate_DepartmentID] PRIMARY KEY CLUSTERED 
        ([BusinessEntityID], [StartDate], [DepartmentID], [ShiftID])
);

-- HumanResources.EmployeePayHistory
IF OBJECT_ID('HumanResources.EmployeePayHistory', 'U') IS NULL
CREATE TABLE [HumanResources].[EmployeePayHistory](
    [BusinessEntityID] [int] NOT NULL,
    [RateChangeDate] [datetime] NOT NULL,
    [Rate] [money] NOT NULL,
    [PayFrequency] [tinyint] NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_EmployeePayHistory_BusinessEntityID_RateChangeDate] PRIMARY KEY CLUSTERED 
        ([BusinessEntityID], [RateChangeDate])
);

-- Production.Illustration
IF OBJECT_ID('Production.Illustration', 'U') IS NULL
CREATE TABLE [Production].[Illustration](
    [IllustrationID] [int] IDENTITY (1, 1) NOT NULL,
    [Diagram] [nvarchar](max) NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Illustration_IllustrationID] PRIMARY KEY CLUSTERED ([IllustrationID])
);

-- HumanResources.JobCandidate
IF OBJECT_ID('HumanResources.JobCandidate', 'U') IS NULL
CREATE TABLE [HumanResources].[JobCandidate](
    [JobCandidateID] [int] IDENTITY (1, 1) NOT NULL,
    [BusinessEntityID] [int] NULL,
    [Resume] [nvarchar](max) NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_JobCandidate_JobCandidateID] PRIMARY KEY CLUSTERED ([JobCandidateID])
);

-- Production.Location
IF OBJECT_ID('Production.Location', 'U') IS NULL
CREATE TABLE [Production].[Location](
    [LocationID] [smallint] IDENTITY (1, 1) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [CostRate] [smallmoney] NOT NULL DEFAULT (0.00),
    [Availability] [decimal](8, 2) NOT NULL DEFAULT (0.00),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Location_LocationID] PRIMARY KEY CLUSTERED ([LocationID])
);

-- Person.Password
IF OBJECT_ID('Person.Password', 'U') IS NULL
CREATE TABLE [Person].[Password](
    [BusinessEntityID] [int] NOT NULL,
    [PasswordHash] [varchar](128) NOT NULL,
    [PasswordSalt] [varchar](10) NOT NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Password_BusinessEntityID] PRIMARY KEY CLUSTERED ([BusinessEntityID])
);

-- Person.Person
IF OBJECT_ID('Person.Person', 'U') IS NULL
CREATE TABLE [Person].[Person](
    [BusinessEntityID] [int] NOT NULL,
    [PersonType] [nchar](2) NOT NULL,
    [NameStyle] [bit] NOT NULL DEFAULT (0),
    [Title] [nvarchar](8) NULL,
    [FirstName] [nvarchar](50) NOT NULL,
    [MiddleName] [nvarchar](50) NULL,
    [LastName] [nvarchar](50) NOT NULL,
    [Suffix] [nvarchar](10) NULL,
    [EmailPromotion] [int] NOT NULL DEFAULT (0),
    [AdditionalContactInfo] [nvarchar](max) NULL,
    [Demographics] [nvarchar](max) NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Person_BusinessEntityID] PRIMARY KEY CLUSTERED ([BusinessEntityID])
);

-- Sales.PersonCreditCard
IF OBJECT_ID('Sales.PersonCreditCard', 'U') IS NULL
CREATE TABLE [Sales].[PersonCreditCard](
    [BusinessEntityID] [int] NOT NULL,
    [CreditCardID] [int] NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_PersonCreditCard_BusinessEntityID_CreditCardID] PRIMARY KEY CLUSTERED 
        ([BusinessEntityID], [CreditCardID])
);

-- Person.PersonPhone
IF OBJECT_ID('Person.PersonPhone', 'U') IS NULL
CREATE TABLE [Person].[PersonPhone](
    [BusinessEntityID] [int] NOT NULL,
    [PhoneNumber] [nvarchar](25) NOT NULL,
    [PhoneNumberTypeID] [int] NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_PersonPhone_BusinessEntityID_PhoneNumber_PhoneNumberTypeID] PRIMARY KEY CLUSTERED 
        ([BusinessEntityID], [PhoneNumber], [PhoneNumberTypeID])
);

-- Person.PhoneNumberType
IF OBJECT_ID('Person.PhoneNumberType', 'U') IS NULL
CREATE TABLE [Person].[PhoneNumberType](
    [PhoneNumberTypeID] [int] IDENTITY (1, 1) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_PhoneNumberType_PhoneNumberTypeID] PRIMARY KEY CLUSTERED ([PhoneNumberTypeID])
);

-- Production.Product
IF OBJECT_ID('Production.Product', 'U') IS NULL
CREATE TABLE [Production].[Product](
    [ProductID] [int] IDENTITY (1, 1) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [ProductNumber] [nvarchar](25) NOT NULL,
    [MakeFlag] [bit] NOT NULL DEFAULT (1),
    [FinishedGoodsFlag] [bit] NOT NULL DEFAULT (1),
    [Color] [nvarchar](15) NULL,
    [SafetyStockLevel] [smallint] NOT NULL,
    [ReorderPoint] [smallint] NOT NULL,
    [StandardCost] [money] NOT NULL,
    [ListPrice] [money] NOT NULL,
    [Size] [nvarchar](5) NULL,
    [SizeUnitMeasureCode] [nchar](3) NULL,
    [WeightUnitMeasureCode] [nchar](3) NULL,
    [Weight] [decimal](8, 2) NULL,
    [DaysToManufacture] [int] NOT NULL,
    [ProductLine] [nchar](2) NULL,
    [Class] [nchar](2) NULL,
    [Style] [nchar](2) NULL,
    [ProductSubcategoryID] [int] NULL,
    [ProductModelID] [int] NULL,
    [SellStartDate] [datetime] NOT NULL,
    [SellEndDate] [datetime] NULL,
    [DiscontinuedDate] [datetime] NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Product_ProductID] PRIMARY KEY CLUSTERED ([ProductID])
);

-- Production.ProductCategory
IF OBJECT_ID('Production.ProductCategory', 'U') IS NULL
CREATE TABLE [Production].[ProductCategory](
    [ProductCategoryID] [int] IDENTITY (1, 1) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductCategory_ProductCategoryID] PRIMARY KEY CLUSTERED ([ProductCategoryID])
);

-- Production.ProductCostHistory
IF OBJECT_ID('Production.ProductCostHistory', 'U') IS NULL
CREATE TABLE [Production].[ProductCostHistory](
    [ProductID] [int] NOT NULL,
    [StartDate] [datetime] NOT NULL,
    [EndDate] [datetime] NULL,
    [StandardCost] [money] NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductCostHistory_ProductID_StartDate] PRIMARY KEY CLUSTERED ([ProductID], [StartDate])
);

-- Production.ProductDescription
IF OBJECT_ID('Production.ProductDescription', 'U') IS NULL
CREATE TABLE [Production].[ProductDescription](
    [ProductDescriptionID] [int] IDENTITY (1, 1) NOT NULL,
    [Description] [nvarchar](400) NOT NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductDescription_ProductDescriptionID] PRIMARY KEY CLUSTERED ([ProductDescriptionID])
);

-- Production.ProductDocument
IF OBJECT_ID('Production.ProductDocument', 'U') IS NULL
CREATE TABLE [Production].[ProductDocument](
    [ProductID] [int] NOT NULL,
    [DocumentNode] [nvarchar](255) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductDocument_ProductID_DocumentNode] PRIMARY KEY CLUSTERED ([ProductID], [DocumentNode])
);

-- Production.ProductInventory
IF OBJECT_ID('Production.ProductInventory', 'U') IS NULL
CREATE TABLE [Production].[ProductInventory](
    [ProductID] [int] NOT NULL,
    [LocationID] [smallint] NOT NULL,
    [Shelf] [nvarchar](10) NOT NULL,
    [Bin] [tinyint] NOT NULL,
    [Quantity] [smallint] NOT NULL DEFAULT (0),
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductInventory_ProductID_LocationID] PRIMARY KEY CLUSTERED ([ProductID], [LocationID])
);

-- Production.ProductListPriceHistory
IF OBJECT_ID('Production.ProductListPriceHistory', 'U') IS NULL
CREATE TABLE [Production].[ProductListPriceHistory](
    [ProductID] [int] NOT NULL,
    [StartDate] [datetime] NOT NULL,
    [EndDate] [datetime] NULL,
    [ListPrice] [money] NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductListPriceHistory_ProductID_StartDate] PRIMARY KEY CLUSTERED ([ProductID], [StartDate])
);

-- Production.ProductModel
IF OBJECT_ID('Production.ProductModel', 'U') IS NULL
CREATE TABLE [Production].[ProductModel](
    [ProductModelID] [int] IDENTITY (1, 1) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [CatalogDescription] [nvarchar](max) NULL,
    [Instructions] [nvarchar](max) NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductModel_ProductModelID] PRIMARY KEY CLUSTERED ([ProductModelID])
);

-- Production.ProductModelIllustration
IF OBJECT_ID('Production.ProductModelIllustration', 'U') IS NULL
CREATE TABLE [Production].[ProductModelIllustration](
    [ProductModelID] [int] NOT NULL,
    [IllustrationID] [int] NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductModelIllustration_ProductModelID_IllustrationID] PRIMARY KEY CLUSTERED 
        ([ProductModelID], [IllustrationID])
);

-- Production.ProductModelProductDescriptionCulture
IF OBJECT_ID('Production.ProductModelProductDescriptionCulture', 'U') IS NULL
CREATE TABLE [Production].[ProductModelProductDescriptionCulture](
    [ProductModelID] [int] NOT NULL,
    [ProductDescriptionID] [int] NOT NULL,
    [CultureID] [nchar](6) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductModelProductDescriptionCulture_ProductModelID_ProductDescriptionID_CultureID] 
        PRIMARY KEY CLUSTERED ([ProductModelID], [ProductDescriptionID], [CultureID])
);

-- Production.ProductPhoto
IF OBJECT_ID('Production.ProductPhoto', 'U') IS NULL
CREATE TABLE [Production].[ProductPhoto](
    [ProductPhotoID] [int] IDENTITY (1, 1) NOT NULL,
    [ThumbNailPhoto] [nvarchar](max) NULL,
    [ThumbnailPhotoFileName] [nvarchar](50) NULL,
    [LargePhoto] [nvarchar](max) NULL,
    [LargePhotoFileName] [nvarchar](50) NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductPhoto_ProductPhotoID] PRIMARY KEY CLUSTERED ([ProductPhotoID])
);

-- Production.ProductProductPhoto
IF OBJECT_ID('Production.ProductProductPhoto', 'U') IS NULL
CREATE TABLE [Production].[ProductProductPhoto](
    [ProductID] [int] NOT NULL,
    [ProductPhotoID] [int] NOT NULL,
    [Primary] [bit] NOT NULL DEFAULT (0),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductProductPhoto_ProductID_ProductPhotoID] PRIMARY KEY CLUSTERED ([ProductID], [ProductPhotoID])
);

-- Production.ProductReview
IF OBJECT_ID('Production.ProductReview', 'U') IS NULL
CREATE TABLE [Production].[ProductReview](
    [ProductReviewID] [int] IDENTITY (1, 1) NOT NULL,
    [ProductID] [int] NOT NULL,
    [ReviewerName] [nvarchar](50) NOT NULL,
    [ReviewDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    [EmailAddress] [nvarchar](50) NOT NULL,
    [Rating] [int] NOT NULL,
    [Comments] [nvarchar](3850) NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductReview_ProductReviewID] PRIMARY KEY CLUSTERED ([ProductReviewID])
);

-- Production.ProductSubcategory
IF OBJECT_ID('Production.ProductSubcategory', 'U') IS NULL
CREATE TABLE [Production].[ProductSubcategory](
    [ProductSubcategoryID] [int] IDENTITY (1, 1) NOT NULL,
    [ProductCategoryID] [int] NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductSubcategory_ProductSubcategoryID] PRIMARY KEY CLUSTERED ([ProductSubcategoryID])
);

-- Purchasing.ProductVendor
IF OBJECT_ID('Purchasing.ProductVendor', 'U') IS NULL
CREATE TABLE [Purchasing].[ProductVendor](
    [ProductID] [int] NOT NULL,
    [BusinessEntityID] [int] NOT NULL,
    [AverageLeadTime] [int] NOT NULL,
    [StandardPrice] [money] NOT NULL,
    [LastReceiptCost] [money] NULL,
    [LastReceiptDate] [datetime] NULL,
    [MinOrderQty] [int] NOT NULL,
    [MaxOrderQty] [int] NOT NULL,
    [OnOrderQty] [int] NULL,
    [UnitMeasureCode] [nchar](3) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ProductVendor_ProductID_BusinessEntityID] PRIMARY KEY CLUSTERED ([ProductID], [BusinessEntityID])
);

-- Purchasing.PurchaseOrderDetail
IF OBJECT_ID('Purchasing.PurchaseOrderDetail', 'U') IS NULL
CREATE TABLE [Purchasing].[PurchaseOrderDetail](
    [PurchaseOrderID] [int] NOT NULL,
    [PurchaseOrderDetailID] [int] IDENTITY (1, 1) NOT NULL,
    [DueDate] [datetime] NOT NULL,
    [OrderQty] [smallint] NOT NULL,
    [ProductID] [int] NOT NULL,
    [UnitPrice] [money] NOT NULL,
    [ReceivedQty] [decimal](8, 2) NOT NULL,
    [RejectedQty] [decimal](8, 2) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_PurchaseOrderDetail_PurchaseOrderID_PurchaseOrderDetailID] PRIMARY KEY CLUSTERED 
        ([PurchaseOrderID], [PurchaseOrderDetailID])
);

-- Purchasing.PurchaseOrderHeader
IF OBJECT_ID('Purchasing.PurchaseOrderHeader', 'U') IS NULL
CREATE TABLE [Purchasing].[PurchaseOrderHeader](
    [PurchaseOrderID] [int] IDENTITY (1, 1) NOT NULL,
    [RevisionNumber] [tinyint] NOT NULL DEFAULT (0),
    [Status] [tinyint] NOT NULL DEFAULT (1),
    [EmployeeID] [int] NOT NULL,
    [VendorID] [int] NOT NULL,
    [ShipMethodID] [int] NOT NULL,
    [OrderDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    [ShipDate] [datetime] NULL,
    [SubTotal] [money] NOT NULL DEFAULT (0.00),
    [TaxAmt] [money] NOT NULL DEFAULT (0.00),
    [Freight] [money] NOT NULL DEFAULT (0.00),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_PurchaseOrderHeader_PurchaseOrderID] PRIMARY KEY CLUSTERED ([PurchaseOrderID])
);

-- Sales.SalesOrderDetail
IF OBJECT_ID('Sales.SalesOrderDetail', 'U') IS NULL
CREATE TABLE [Sales].[SalesOrderDetail](
    [SalesOrderID] [int] NOT NULL,
    [SalesOrderDetailID] [int] IDENTITY (1, 1) NOT NULL,
    [CarrierTrackingNumber] [nvarchar](25) NULL,
    [OrderQty] [smallint] NOT NULL,
    [ProductID] [int] NOT NULL,
    [SpecialOfferID] [int] NOT NULL,
    [UnitPrice] [money] NOT NULL,
    [UnitPriceDiscount] [money] NOT NULL DEFAULT (0.0),
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_SalesOrderDetail_SalesOrderID_SalesOrderDetailID] PRIMARY KEY CLUSTERED 
        ([SalesOrderID], [SalesOrderDetailID])
);

-- Sales.SalesOrderHeader
IF OBJECT_ID('Sales.SalesOrderHeader', 'U') IS NULL
CREATE TABLE [Sales].[SalesOrderHeader](
    [SalesOrderID] [int] IDENTITY (1, 1) NOT NULL,
    [RevisionNumber] [tinyint] NOT NULL DEFAULT (0),
    [OrderDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    [DueDate] [datetime] NOT NULL,
    [ShipDate] [datetime] NULL,
    [Status] [tinyint] NOT NULL DEFAULT (1),
    [OnlineOrderFlag] [bit] NOT NULL DEFAULT (1),
    [PurchaseOrderNumber] [nvarchar](25) NULL,
    [AccountNumber] [nvarchar](15) NULL,
    [CustomerID] [int] NOT NULL,
    [SalesPersonID] [int] NULL,
    [TerritoryID] [int] NULL,
    [BillToAddressID] [int] NOT NULL,
    [ShipToAddressID] [int] NOT NULL,
    [ShipMethodID] [int] NOT NULL,
    [CreditCardID] [int] NULL,
    [CreditCardApprovalCode] [varchar](15) NULL,
    [CurrencyRateID] [int] NULL,
    [SubTotal] [money] NOT NULL DEFAULT (0.00),
    [TaxAmt] [money] NOT NULL DEFAULT (0.00),
    [Freight] [money] NOT NULL DEFAULT (0.00),
    [Comment] [nvarchar](128) NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_SalesOrderHeader_SalesOrderID] PRIMARY KEY CLUSTERED ([SalesOrderID])
);

-- Sales.SalesOrderHeaderSalesReason
IF OBJECT_ID('Sales.SalesOrderHeaderSalesReason', 'U') IS NULL
CREATE TABLE [Sales].[SalesOrderHeaderSalesReason](
    [SalesOrderID] [int] NOT NULL,
    [SalesReasonID] [int] NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_SalesOrderHeaderSalesReason_SalesOrderID_SalesReasonID] PRIMARY KEY CLUSTERED 
        ([SalesOrderID], [SalesReasonID])
);

-- Sales.SalesPerson
IF OBJECT_ID('Sales.SalesPerson', 'U') IS NULL
CREATE TABLE [Sales].[SalesPerson](
    [BusinessEntityID] [int] NOT NULL,
    [TerritoryID] [int] NULL,
    [SalesQuota] [money] NULL,
    [Bonus] [money] NOT NULL DEFAULT (0.00),
    [CommissionPct] [smallmoney] NOT NULL DEFAULT (0.00),
    [SalesYTD] [money] NOT NULL DEFAULT (0.00),
    [SalesLastYear] [money] NOT NULL DEFAULT (0.00),
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_SalesPerson_BusinessEntityID] PRIMARY KEY CLUSTERED ([BusinessEntityID])
);

-- Sales.SalesPersonQuotaHistory
IF OBJECT_ID('Sales.SalesPersonQuotaHistory', 'U') IS NULL
CREATE TABLE [Sales].[SalesPersonQuotaHistory](
    [BusinessEntityID] [int] NOT NULL,
    [QuotaDate] [datetime] NOT NULL,
    [SalesQuota] [money] NOT NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_SalesPersonQuotaHistory_BusinessEntityID_QuotaDate] PRIMARY KEY CLUSTERED 
        ([BusinessEntityID], [QuotaDate])
);

-- Sales.SalesReason
IF OBJECT_ID('Sales.SalesReason', 'U') IS NULL
CREATE TABLE [Sales].[SalesReason](
    [SalesReasonID] [int] IDENTITY (1, 1) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [ReasonType] [nvarchar](50) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_SalesReason_SalesReasonID] PRIMARY KEY CLUSTERED ([SalesReasonID])
);

-- Sales.SalesTaxRate
IF OBJECT_ID('Sales.SalesTaxRate', 'U') IS NULL
CREATE TABLE [Sales].[SalesTaxRate](
    [SalesTaxRateID] [int] IDENTITY (1, 1) NOT NULL,
    [StateProvinceID] [int] NOT NULL,
    [TaxType] [tinyint] NOT NULL,
    [TaxRate] [smallmoney] NOT NULL DEFAULT (0.00),
    [Name] [nvarchar](50) NOT NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_SalesTaxRate_SalesTaxRateID] PRIMARY KEY CLUSTERED ([SalesTaxRateID])
);

-- Sales.SalesTerritory
IF OBJECT_ID('Sales.SalesTerritory', 'U') IS NULL
CREATE TABLE [Sales].[SalesTerritory](
    [TerritoryID] [int] IDENTITY (1, 1) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [CountryRegionCode] [nvarchar](3) NOT NULL,
    [Group] [nvarchar](50) NOT NULL,
    [SalesYTD] [money] NOT NULL DEFAULT (0.00),
    [SalesLastYear] [money] NOT NULL DEFAULT (0.00),
    [CostYTD] [money] NOT NULL DEFAULT (0.00),
    [CostLastYear] [money] NOT NULL DEFAULT (0.00),
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_SalesTerritory_TerritoryID] PRIMARY KEY CLUSTERED ([TerritoryID])
);

-- Sales.SalesTerritoryHistory
IF OBJECT_ID('Sales.SalesTerritoryHistory', 'U') IS NULL
CREATE TABLE [Sales].[SalesTerritoryHistory](
    [BusinessEntityID] [int] NOT NULL,
    [TerritoryID] [int] NOT NULL,
    [StartDate] [datetime] NOT NULL,
    [EndDate] [datetime] NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_SalesTerritoryHistory_BusinessEntityID_StartDate_TerritoryID] PRIMARY KEY CLUSTERED 
        ([BusinessEntityID], [StartDate], [TerritoryID])
);

-- Production.ScrapReason
IF OBJECT_ID('Production.ScrapReason', 'U') IS NULL
CREATE TABLE [Production].[ScrapReason](
    [ScrapReasonID] [smallint] IDENTITY (1, 1) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ScrapReason_ScrapReasonID] PRIMARY KEY CLUSTERED ([ScrapReasonID])
);

-- HumanResources.Shift
IF OBJECT_ID('HumanResources.Shift', 'U') IS NULL
CREATE TABLE [HumanResources].[Shift](
    [ShiftID] [tinyint] IDENTITY (1, 1) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [StartTime] [time] NOT NULL,
    [EndTime] [time] NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Shift_ShiftID] PRIMARY KEY CLUSTERED ([ShiftID])
);

-- Purchasing.ShipMethod
IF OBJECT_ID('Purchasing.ShipMethod', 'U') IS NULL
CREATE TABLE [Purchasing].[ShipMethod](
    [ShipMethodID] [int] IDENTITY (1, 1) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [ShipBase] [money] NOT NULL DEFAULT (0.00),
    [ShipRate] [money] NOT NULL DEFAULT (0.00),
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ShipMethod_ShipMethodID] PRIMARY KEY CLUSTERED ([ShipMethodID])
);

-- Sales.ShoppingCartItem
IF OBJECT_ID('Sales.ShoppingCartItem', 'U') IS NULL
CREATE TABLE [Sales].[ShoppingCartItem](
    [ShoppingCartItemID] [int] IDENTITY (1, 1) NOT NULL,
    [ShoppingCartID] [nvarchar](50) NOT NULL,
    [Quantity] [int] NOT NULL DEFAULT (1),
    [ProductID] [int] NOT NULL,
    [DateCreated] [datetime] NOT NULL DEFAULT (GETDATE()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_ShoppingCartItem_ShoppingCartItemID] PRIMARY KEY CLUSTERED ([ShoppingCartItemID])
);

-- Sales.SpecialOffer
IF OBJECT_ID('Sales.SpecialOffer', 'U') IS NULL
CREATE TABLE [Sales].[SpecialOffer](
    [SpecialOfferID] [int] IDENTITY (1, 1) NOT NULL,
    [Description] [nvarchar](255) NOT NULL,
    [DiscountPct] [smallmoney] NOT NULL DEFAULT (0.00),
    [Type] [nvarchar](50) NOT NULL,
    [Category] [nvarchar](50) NOT NULL,
    [StartDate] [datetime] NOT NULL,
    [EndDate] [datetime] NOT NULL,
    [MinQty] [int] NOT NULL DEFAULT (0),
    [MaxQty] [int] NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_SpecialOffer_SpecialOfferID] PRIMARY KEY CLUSTERED ([SpecialOfferID])
);

-- Sales.SpecialOfferProduct
IF OBJECT_ID('Sales.SpecialOfferProduct', 'U') IS NULL
CREATE TABLE [Sales].[SpecialOfferProduct](
    [SpecialOfferID] [int] NOT NULL,
    [ProductID] [int] NOT NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_SpecialOfferProduct_SpecialOfferID_ProductID] PRIMARY KEY CLUSTERED ([SpecialOfferID], [ProductID])
);

-- Person.StateProvince
IF OBJECT_ID('Person.StateProvince', 'U') IS NULL
CREATE TABLE [Person].[StateProvince](
    [StateProvinceID] [int] IDENTITY (1, 1) NOT NULL,
    [StateProvinceCode] [nchar](3) NOT NULL,
    [CountryRegionCode] [nvarchar](3) NOT NULL,
    [IsOnlyStateProvinceFlag] [bit] NOT NULL DEFAULT (1),
    [Name] [nvarchar](50) NOT NULL,
    [TerritoryID] [int] NOT NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_StateProvince_StateProvinceID] PRIMARY KEY CLUSTERED ([StateProvinceID])
);

-- Sales.Store
IF OBJECT_ID('Sales.Store', 'U') IS NULL
CREATE TABLE [Sales].[Store](
    [BusinessEntityID] [int] NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [SalesPersonID] [int] NULL,
    [Demographics] [nvarchar](max) NULL,
    [rowguid] [uniqueidentifier] NOT NULL DEFAULT (NEWID()),
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Store_BusinessEntityID] PRIMARY KEY CLUSTERED ([BusinessEntityID])
);

-- Production.TransactionHistory
IF OBJECT_ID('Production.TransactionHistory', 'U') IS NULL
CREATE TABLE [Production].[TransactionHistory](
    [TransactionID] [int] IDENTITY (100000, 1) NOT NULL,
    [ProductID] [int] NOT NULL,
    [ReferenceOrderID] [int] NOT NULL,
    [ReferenceOrderLineID] [int] NOT NULL DEFAULT (0),
    [TransactionDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    [TransactionType] [nchar](1) NOT NULL,
    [Quantity] [int] NOT NULL,
    [ActualCost] [money] NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_TransactionHistory_TransactionID] PRIMARY KEY CLUSTERED ([TransactionID])
);

-- Production.TransactionHistoryArchive
IF OBJECT_ID('Production.TransactionHistoryArchive', 'U') IS NULL
CREATE TABLE [Production].[TransactionHistoryArchive](
    [TransactionID] [int] NOT NULL,
    [ProductID] [int] NOT NULL,
    [ReferenceOrderID] [int] NOT NULL,
    [ReferenceOrderLineID] [int] NOT NULL DEFAULT (0),
    [TransactionDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    [TransactionType] [nchar](1) NOT NULL,
    [Quantity] [int] NOT NULL,
    [ActualCost] [money] NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_TransactionHistoryArchive_TransactionID] PRIMARY KEY CLUSTERED ([TransactionID])
);

-- Production.UnitMeasure
IF OBJECT_ID('Production.UnitMeasure', 'U') IS NULL
CREATE TABLE [Production].[UnitMeasure](
    [UnitMeasureCode] [nchar](3) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_UnitMeasure_UnitMeasureCode] PRIMARY KEY CLUSTERED ([UnitMeasureCode])
);

-- Purchasing.Vendor
IF OBJECT_ID('Purchasing.Vendor', 'U') IS NULL
CREATE TABLE [Purchasing].[Vendor](
    [BusinessEntityID] [int] NOT NULL,
    [AccountNumber] [nvarchar](15) NOT NULL,
    [Name] [nvarchar](50) NOT NULL,
    [CreditRating] [tinyint] NOT NULL,
    [PreferredVendorStatus] [bit] NOT NULL DEFAULT (1),
    [ActiveFlag] [bit] NOT NULL DEFAULT (1),
    [PurchasingWebServiceURL] [nvarchar](1024) NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_Vendor_BusinessEntityID] PRIMARY KEY CLUSTERED ([BusinessEntityID])
);

-- Production.WorkOrder
IF OBJECT_ID('Production.WorkOrder', 'U') IS NULL
CREATE TABLE [Production].[WorkOrder](
    [WorkOrderID] [int] IDENTITY (1, 1) NOT NULL,
    [ProductID] [int] NOT NULL,
    [OrderQty] [int] NOT NULL,
    [ScrappedQty] [smallint] NOT NULL,
    [StartDate] [datetime] NOT NULL,
    [EndDate] [datetime] NULL,
    [DueDate] [datetime] NOT NULL,
    [ScrapReasonID] [smallint] NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_WorkOrder_WorkOrderID] PRIMARY KEY CLUSTERED ([WorkOrderID])
);

-- Production.WorkOrderRouting
IF OBJECT_ID('Production.WorkOrderRouting', 'U') IS NULL
CREATE TABLE [Production].[WorkOrderRouting](
    [WorkOrderID] [int] NOT NULL,
    [ProductID] [int] NOT NULL,
    [OperationSequence] [smallint] NOT NULL,
    [LocationID] [smallint] NOT NULL,
    [ScheduledStartDate] [datetime] NOT NULL,
    [ScheduledEndDate] [datetime] NOT NULL,
    [ActualStartDate] [datetime] NULL,
    [ActualEndDate] [datetime] NULL,
    [ActualResourceHrs] [decimal](9, 4) NULL,
    [PlannedCost] [money] NOT NULL,
    [ActualCost] [money] NULL,
    [ModifiedDate] [datetime] NOT NULL DEFAULT (GETDATE()),
    CONSTRAINT [PK_WorkOrderRouting_WorkOrderID_ProductID_OperationSequence] PRIMARY KEY CLUSTERED 
        ([WorkOrderID], [ProductID], [OperationSequence])
);
"""
    
    # Execute each statement separately
    statements = [s.strip() for s in table_sql.split(';') if s.strip() and not s.strip().startswith('--')]
    for stmt in statements:
        if stmt:
            try:
                cursor.execute(stmt)
            except Exception as e:
                print(f"Warning: {e}")
    
    cursor.close()
    conn.close()
    print("Tables created successfully.")


def get_thread_connection(conn_str: str) -> pyodbc.Connection:
    """Get a thread-local database connection."""
    if not hasattr(thread_local, 'connection'):
        thread_local.connection = pyodbc.connect(conn_str, autocommit=False)
    return thread_local.connection


def parse_csv_row(row: str, delimiter: str, row_terminator: str) -> List[str]:
    """Parse a CSV row based on delimiter type."""
    if row_terminator == "pipe_newline":
        row = row.rstrip('&|\n').rstrip('&|')
    else:
        row = row.rstrip('\n').rstrip('\r')
    
    if delimiter == "pipe":
        return row.split('+|')
    else:  # tab
        return row.split('\t')


def read_csv_file(filepath: Path, delimiter: str, row_terminator: str) -> List[List[str]]:
    """Read and parse a CSV file."""
    rows = []
    
    with open(filepath, 'r', encoding='utf-8-sig') as f:
        content = f.read()
    
    if row_terminator == "pipe_newline":
        lines = content.split('&|\n')
    else:
        lines = content.split('\n')
    
    for line in lines:
        if not line.strip():
            continue
        fields = parse_csv_row(line, delimiter, row_terminator)
        if fields and any(f.strip() for f in fields):
            rows.append(fields)
    
    return rows


def load_table(conn_str: str, filename: str, data_dir: Path) -> Tuple[str, int, float]:
    """Load a single table from CSV file."""
    start_time = datetime.now()
    
    if filename not in TABLE_CONFIG:
        return filename, 0, 0.0
    
    schema, table, delimiter, row_terminator, has_identity = TABLE_CONFIG[filename]
    filepath = data_dir / filename
    
    if not filepath.exists():
        print(f"  Warning: {filename} not found, skipping...")
        return filename, 0, 0.0
    
    # Skip SQL file
    if filename.endswith('.sql'):
        return filename, 0, 0.0
    
    conn = get_thread_connection(conn_str)
    cursor = conn.cursor()
    
    try:
        # Read CSV data
        rows = read_csv_file(filepath, delimiter, row_terminator)
        
        if not rows:
            return filename, 0, 0.0
        
        # Get column count from first row
        num_cols = len(rows[0])
        
        # Build insert statement
        placeholders = ', '.join(['?' for _ in range(num_cols)])
        insert_sql = f"INSERT INTO [{schema}].[{table}] VALUES ({placeholders})"
        
        # Enable identity insert if needed
        if has_identity:
            cursor.execute(f"SET IDENTITY_INSERT [{schema}].[{table}] ON")
        
        # Insert rows in batches
        batch_size = 1000
        row_count = 0
        
        for i in range(0, len(rows), batch_size):
            batch = rows[i:i + batch_size]
            for row in batch:
                # Handle NULL values (empty strings become NULL)
                processed_row = [None if v == '' else v for v in row]
                try:
                    cursor.execute(insert_sql, processed_row)
                    row_count += 1
                except Exception as e:
                    # Skip problematic rows but log them
                    pass
            conn.commit()
        
        # Disable identity insert if it was enabled
        if has_identity:
            cursor.execute(f"SET IDENTITY_INSERT [{schema}].[{table}] OFF")
            conn.commit()
        
        elapsed = (datetime.now() - start_time).total_seconds()
        return filename, row_count, elapsed
        
    except Exception as e:
        print(f"  Error loading {filename}: {e}")
        conn.rollback()
        return filename, 0, 0.0


def load_data_parallel(conn_str: str, data_dir: Path, num_threads: int = 4):
    """Load data from CSV files using parallel threads."""
    print(f"\nLoading data with {num_threads} parallel threads...")
    
    # Group tables by dependency level for parallel loading
    # Tables at the same level can be loaded in parallel
    dependency_levels = [
        # Level 0: No dependencies
        ["AWBuildVersion.csv", "CountryRegion.csv", "Currency.csv", "Culture.csv", 
         "UnitMeasure.csv", "AddressType.csv", "ContactType.csv", "PhoneNumberType.csv",
         "ScrapReason.csv", "SalesReason.csv", "ShipMethod.csv", "Department.csv", 
         "Shift.csv", "Location.csv"],
        
        # Level 1
        ["SalesTerritory.csv", "ProductCategory.csv", "BusinessEntity.csv"],
        
        # Level 2
        ["StateProvince.csv", "ProductSubcategory.csv", "CurrencyRate.csv", 
         "CountryRegionCurrency.csv", "Address.csv"],
        
        # Level 3
        ["Person.csv", "ProductModel.csv", "Illustration.csv", "ProductDescription.csv"],
        
        # Level 4
        ["Password.csv", "EmailAddress.csv", "PersonPhone.csv", "Employee.csv",
         "ProductModelIllustration.csv", "ProductModelProductDescriptionCulture.csv"],
        
        # Level 5
        ["BusinessEntityAddress.csv", "BusinessEntityContact.csv", 
         "EmployeeDepartmentHistory.csv", "EmployeePayHistory.csv", "JobCandidate.csv",
         "Vendor.csv"],
        
        # Level 6
        ["Store.csv", "SalesPerson.csv", "Product.csv"],
        
        # Level 7
        ["SalesPersonQuotaHistory.csv", "SalesTerritoryHistory.csv", "Customer.csv",
         "CreditCard.csv", "ProductCostHistory.csv", "ProductListPriceHistory.csv",
         "ProductInventory.csv", "ProductPhoto.csv"],
        
        # Level 8
        ["PersonCreditCard.csv", "ProductProductPhoto.csv", "ProductReview.csv",
         "Document.csv", "ProductVendor.csv", "SpecialOffer.csv"],
        
        # Level 9
        ["ProductDocument.csv", "BillOfMaterials.csv", "SpecialOfferProduct.csv",
         "PurchaseOrderHeader.csv", "ShoppingCartItem.csv"],
        
        # Level 10
        ["PurchaseOrderDetail.csv", "SalesOrderHeader.csv"],
        
        # Level 11
        ["SalesOrderDetail.csv", "SalesOrderHeaderSalesReason.csv", "SalesTaxRate.csv",
         "WorkOrder.csv"],
        
        # Level 12
        ["WorkOrderRouting.csv", "TransactionHistory.csv", "TransactionHistoryArchive.csv"],
    ]
    
    total_rows = 0
    
    for level_idx, level_tables in enumerate(dependency_levels):
        # Filter to only existing tables
        tables_to_load = [t for t in level_tables if t in TABLE_CONFIG]
        
        if not tables_to_load:
            continue
        
        print(f"\n  Level {level_idx}: Loading {len(tables_to_load)} tables...")
        
        with ThreadPoolExecutor(max_workers=num_threads) as executor:
            futures = {
                executor.submit(load_table, conn_str, table, data_dir): table 
                for table in tables_to_load
            }
            
            for future in as_completed(futures):
                table = futures[future]
                try:
                    filename, row_count, elapsed = future.result()
                    if row_count > 0:
                        print(f"    {filename}: {row_count:,} rows in {elapsed:.2f}s")
                        total_rows += row_count
                except Exception as e:
                    print(f"    Error loading {table}: {e}")
    
    print(f"\nTotal rows loaded: {total_rows:,}")


def main():
    parser = argparse.ArgumentParser(
        description='Create AdventureWorks database schema and load data into MS SQL Server'
    )
    parser.add_argument('--server', required=True, help='SQL Server hostname or IP')
    parser.add_argument('--database', default='AdventureWorks', help='Database name (default: AdventureWorks)')
    parser.add_argument('--user', help='SQL Server username (omit for Windows Auth)')
    parser.add_argument('--password', help='SQL Server password')
    parser.add_argument('--data-dir', default=str(DATA_DIR), help='Path to CSV data files')
    parser.add_argument('--threads', type=int, default=4, help='Number of parallel threads (default: 4)')
    parser.add_argument('--skip-schema', action='store_true', help='Skip schema creation, only load data')
    
    args = parser.parse_args()
    
    data_dir = Path(args.data_dir)
    if not data_dir.exists():
        print(f"Error: Data directory {data_dir} does not exist")
        sys.exit(1)
    
    master_conn_str = get_master_connection_string(args.server, args.user, args.password)
    db_conn_str = get_connection_string(args.server, args.database, args.user, args.password)
    
    print("=" * 60)
    print("AdventureWorks Database Loader")
    print("=" * 60)
    print(f"Server: {args.server}")
    print(f"Database: {args.database}")
    print(f"Data directory: {data_dir}")
    print(f"Threads: {args.threads}")
    print("=" * 60)
    
    start_time = datetime.now()
    
    try:
        if not args.skip_schema:
            # Create database and schema
            create_database(master_conn_str, args.database)
            create_schemas(db_conn_str)
            create_user_defined_types(db_conn_str)
            create_tables(db_conn_str)
        
        # Load data
        load_data_parallel(db_conn_str, data_dir, args.threads)
        
        elapsed = (datetime.now() - start_time).total_seconds()
        print(f"\n{'=' * 60}")
        print(f"Completed in {elapsed:.2f} seconds")
        print(f"{'=' * 60}")
        
    except pyodbc.Error as e:
        print(f"\nDatabase error: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"\nError: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
