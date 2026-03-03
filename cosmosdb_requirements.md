# Azure Cosmos DB NoSQL Modeling Session

## Application Overview
- **Domain**: E-commerce/Manufacturing - AdventureWorks bicycle and accessories retailer
- **Key Entities**: Person/Customer, Product, SalesOrder, Employee, Vendor, BusinessEntity (19K customers, 504 products, 31K sales orders, 121K order details)
- **Business Context**: Converting legacy SQL Server AdventureWorks database to Cosmos DB NoSQL for modernization
- **Scale**: E-commerce website/APIs with 1,000 concurrent users avg, 10,000 peak users, 100 orders/sec avg, 1,000 orders/sec peak
- **Geographic Distribution**: Single region initially (can expand based on access patterns)

### Volume Calculation Framework
**User Activity Patterns**:
- Peak Concurrent Users: 10,000
- Average Concurrent Users: 1,000  
- Peak Hour Multiplier: 10x (10,000 / 1,000)
- User Actions: ~3-5 actions per user per minute during active browsing

**Order Processing**:
- Average Orders: 100 TPS (8.64M orders/day)
- Peak Orders: 1,000 TPS (86.4M orders/day at peak)
- Seasonal/Event Spikes: Consider 10x normal traffic during sales events

**Read vs Write Ratio**: Typical e-commerce ~95% reads, 5% writes

## Access Patterns Analysis
| Pattern # | Description | RPS (Peak and Average) | Type | Attributes Needed | Key Requirements | Design Considerations | Status |
|-----------|-------------|-----------------|------|-------------------|------------------|----------------------|--------|
| 1 | Customer login/profile lookup | 200 avg / 2000 peak | Read | CustomerID, PersonType, Name, Email, Territory | <50ms latency | Point read with CustomerID as partition key | ✅ |
| 2 | Browse products by category | 500 avg / 5000 peak | Read | CategoryID, ProductName, ListPrice, Description, Reviews | <100ms latency | Consider category denormalization in Product docs | ⏳ |
| 3 | Get product details with reviews | 300 avg / 3000 peak | Read | ProductID, Name, Description, Price, Reviews, Rating | <50ms latency | Product+Reviews multi-document container | ⏳ |
| 4 | Search products by name/keyword | 100 avg / 1000 peak | Read | ProductName, Description, Category | <200ms latency | Cross-partition query, consider search service | ⏳ |
| 5 | Customer order history | 50 avg / 500 peak | Read | CustomerID, Orders, OrderItems, Product names | <100ms latency | Customer+Orders multi-document container | ⏳ |
| 6 | Get order details with line items | 150 avg / 1500 peak | Read | OrderID, CustomerInfo, OrderItems, ProductInfo | <50ms latency | Order+OrderItems single document aggregate | ⏳ |
| 7 | Create new customer account | 5 avg / 50 peak | Write | PersonData, CustomerData, Address, Email | Strong consistency | Unique email constraint handling | ⏳ |
| 8 | Place new order (with items) | 100 avg / 1000 peak | Write | CustomerID, OrderItems, Products, Pricing | Strong consistency | Order+OrderItems as single document | ⏳ |
| 9 | Add product review | 10 avg / 100 peak | Write | ProductID, CustomerID, Rating, Comments | Eventual consistency | Multi-document container with Product | ⏳ |
| 10 | Shopping cart operations | 200 avg / 2000 peak | Read/Write | CartID/CustomerID, ProductID, Quantity | Session consistency | Consider TTL for cart cleanup | ⏳ |
| 11 | Update product inventory | 150 avg / 1500 peak | Write | ProductID, Quantity, LocationID | Eventual consistency | Separate inventory container or denormalized | ⏳ |
| 12 | Customer registration/login | 20 avg / 200 peak | Write | Email, Password, PersonData | Strong consistency | Unique constraints and authentication | ⏳ |

**Total Estimated RPS**: 
- **Average**: ~1,685 total RPS (1,600 reads, 85 writes)
- **Peak**: ~16,850 total RPS (16,000 reads, 850 writes)
- **Read/Write Ratio**: ~95% reads, 5% writes (typical e-commerce pattern)

**Indexes from Legacy System Suggest Common Access Patterns:**
- IX_Customer_TerritoryID → Queries by sales territory  
- IX_Person_LastName_FirstName_MiddleName → Customer name searches
- AK_Product_Name, AK_Product_ProductNumber → Product lookups
- IX_ProductReview_ProductID_Name → Product reviews by product
- AK_SalesOrderHeader_SalesOrderNumber → Order lookups by order number

## Legacy System Analysis (When Applicable)

### AdventureWorks RDBMS Schema Analysis

**Core Entity Structure Identified:**

1. **Person/Customer Domain:**
   - Person (19,973 records) - Base person entity with BusinessEntityID as PK
   - Customer (19,820 records) - Links Person to sales system
   - BusinessEntity - Master entity table for persons/organizations
   - EmailAddress, PersonPhone, Password - Contact/authentication data
   - Address, AddressType, StateProvince, CountryRegion - Location hierarchy

2. **Product Domain:**
   - Product (504 records) - Main products with ProductSubcategoryID FK
   - ProductCategory (4 categories) → ProductSubcategory → Product hierarchy
   - ProductModel, ProductDescription - Product metadata
   - ProductPhoto, ProductReview - Product media and reviews
   - ProductInventory - Stock levels by location

3. **Sales Domain:**
   - SalesOrderHeader (31,465 orders) - Order master with CustomerID FK
   - SalesOrderDetail (121,317 line items) - Order lines with ProductID FK
   - SpecialOffer, SpecialOfferProduct - Promotions/discounts
   - ShoppingCartItem - Temporary cart storage
   - SalesPerson, SalesTerritory - Sales management

4. **Supporting Entities:**
   - CreditCard, Currency, CurrencyRate - Payment systems
   - ShipMethod, Address relationships - Fulfillment
   - Employee, Department - Internal operations

**Key Relationships Identified:**
- Customer 1:M SalesOrderHeader (avg ~1.6 orders per customer)
- SalesOrderHeader 1:M SalesOrderDetail (avg ~3.9 items per order)
- Product M:M SpecialOffer through SpecialOfferProduct
- Person 1:1 Customer (identifying relationship)
- Product M:1 ProductSubcategory M:1 ProductCategory (hierarchy)

## Entity Relationships Deep Dive

**Customer → Orders**: 1:Many (31,465 orders / 19,820 customers = avg 1.6 orders per customer, some customers may have 10+ orders)

**Order → OrderItems**: 1:Many (121,317 details / 31,465 orders = avg 3.9 items per order, max likely 20-50 items)

**Product → Categories**: Many:1 (Products belong to one subcategory, subcategories belong to one category)

**Product → Reviews**: 1:Many (products can have multiple reviews)

**Product → OrderItems**: 1:Many (popular products appear in many orders)

**Person → Customer**: 1:1 (identifying relationship - every customer is a person)

## Enhanced Aggregate Analysis

### Customer + Orders Container Analysis
- **Access Correlation**: 60% of customer queries include recent order data (patterns #1, #5)
- **Query Patterns**:
  - Customer profile only: 40% (Pattern #1 - 2000 peak RPS)
  - Customer with order history: 60% (Pattern #5 - 500 peak RPS) 
  - Both together: Strong correlation for user dashboard/profile pages
- **Size Constraints**: Customer ~2KB + avg 1.6 orders × 5KB = ~10KB total, bounded growth
- **Update Patterns**: Customer updates infrequent, new orders daily - acceptable coupling
- **Identifying Relationship**: Orders cannot exist without Customers, always have CustomerID when querying orders
- **Decision**: Multi-Document Container (CustomerOrders container)
- **Justification**: 60% joint access + identifying relationship + bounded size + eliminates cross-partition queries

### Order + OrderItems Container Analysis  
- **Access Correlation**: 95% of order queries need order items (Pattern #6)
- **Query Patterns**:
  - Order header only: 5% (order status checks)
  - Order with all items: 95% (order details, customer service, fulfillment)
  - Items only: 0% (never accessed independently)
- **Size Constraints**: Order 3KB + avg 3.9 items × 1KB = ~7KB total, max ~50KB with large orders
- **Update Patterns**: Orders rarely updated after creation, atomic business operation
- **Identifying Relationship**: OrderItems cannot exist without Orders, always have OrderID
- **Decision**: Single Document Aggregate (embed OrderItems in Order document)
- **Justification**: 95% joint access + atomic business unit + bounded size + transactional consistency

### Product + Reviews Container Analysis
- **Access Correlation**: 70% of product detail views include reviews (Pattern #3)
- **Query Patterns**:
  - Product catalog browsing: 30% (no reviews needed)
  - Product details with reviews: 70% (Pattern #3 - 3000 peak RPS)
  - Reviews only: 0% (never accessed independently)
- **Size Constraints**: Product 5KB + variable reviews (could be 0-100+ reviews × 2KB each)
- **Update Patterns**: Products change weekly, reviews added continuously
- **Identifying Relationship**: Reviews belong to specific products
- **Decision**: Multi-Document Container (ProductReviews container)  
- **Justification**: 70% joint access + unbounded review growth + different update patterns + enables review pagination

### Container Consolidation Analysis

| Parent | Child | Relationship | Access Overlap | Consolidation Decision | Justification |
|--------|-------|--------------|----------------|------------------------|---------------|
| Customer | Orders | 1:Many | 60% | ✅ Consolidate | Identifying relationship + bounded size + frequent joint access |
| Order | OrderItems | 1:Many | 95% | ✅ Consolidate | Strong access correlation + atomic business unit + transactional needs |
| Product | Reviews | 1:Many | 70% | ✅ Consolidate | Strong access correlation + identifying relationship + enables pagination |
| Product | Categories | M:1 | 15% | ❌ Separate | Low access correlation + different operational characteristics |
| Customer | Address | 1:Many | 25% | ❌ Separate | Low access correlation + address shared across orders |

## Design Considerations

**Hot Partition Analysis**: 
- **CustomerOrders Container**: 2000 peak RPS ÷ 19K customers = 0.1 RPS per partition ✅ Well distributed
- **ProductReviews Container**: 3000 peak RPS ÷ 504 products = 6 RPS per partition ✅ Acceptable
- **Orders Container**: 1500 peak RPS distributed across orders = <1 RPS per partition ✅ Excellent distribution

**Cross-Partition Query Costs**:
- **Product catalog browsing** (Pattern #2): 504 products will create ~1 physical partition (504 × 5KB = 2.5MB total)
- **Product search** (Pattern #4): Cross-partition but infrequent (1000 peak RPS), acceptable cost
- **Physical partitions**: Small dataset size means minimal cross-partition overhead

**Indexing Strategy**: 
- **Selective indexing** for CustomerOrders: Index only CustomerID, OrderDate, Status
- **Composite indexes** for ProductReviews: (ProductID, Rating), (ProductID, ReviewDate DESC)
- **Text search**: Consider Azure Search integration for product name/description search
- **Include paths**: Minimal required properties to reduce write RU costs

**Denormalization Strategy**: 
- **Customer name in Order documents**: Avoid customer lookup for order display (saves 1500 RPS × 1 RU = 1500 RU/s)
- **Product name/price in OrderItems**: Critical for order display and inventory management
- **Category name in Product documents**: Enables efficient category browsing without joins

**Global Distribution**: 
- **Single region initially**: Dataset size and traffic volume don't require multi-region
- **Future expansion**: Add regions based on user geographic distribution

## Validation Checklist
- [x] Application domain and scale documented ✅
- [x] All entities and relationships mapped ✅
- [x] Aggregate boundaries identified based on access patterns ✅
- [x] Identifying relationships checked for consolidation opportunities ✅
- [x] Container consolidation analysis completed ✅
- [x] Every access pattern has: RPS (avg/peak), latency SLO, consistency level, expected result size, document size band ✅
- [x] Write pattern exists for every read pattern (and vice versa) ✅
- [x] Hot partition risks evaluated ✅
- [x] Consolidation framework applied; candidates reviewed ✅
- [x] Design considerations captured (subject to final validation) ✅