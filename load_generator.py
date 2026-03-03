#!/usr/bin/env python3
"""
AdventureWorks Load Generator for MS SQL Server.
Generates INSERT/UPDATE/DELETE operations while preserving referential integrity.

Requirements:
    pip install pyodbc

Usage:
    python load_generator.py --server SERVER --database DATABASE \
        --threads 4 --insert 50 --update 40 --delete 10 --duration 60
"""

import argparse
import random
import string
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta
from queue import Queue
from typing import Dict, List, Optional, Tuple
import uuid

try:
    import pyodbc
except ImportError:
    print("Error: pyodbc is required. Install with: pip install pyodbc")
    sys.exit(1)


@dataclass
class Stats:
    """Thread-safe statistics tracker."""
    inserts: int = 0
    updates: int = 0
    deletes: int = 0
    errors: int = 0
    lock: threading.Lock = None
    
    def __post_init__(self):
        self.lock = threading.Lock()
    
    def record_insert(self):
        with self.lock:
            self.inserts += 1
    
    def record_update(self):
        with self.lock:
            self.updates += 1
    
    def record_delete(self):
        with self.lock:
            self.deletes += 1
    
    def record_error(self):
        with self.lock:
            self.errors += 1
    
    def total(self) -> int:
        return self.inserts + self.updates + self.deletes
    
    def __str__(self) -> str:
        total = self.total()
        return (f"Inserts: {self.inserts:,} | Updates: {self.updates:,} | "
                f"Deletes: {self.deletes:,} | Errors: {self.errors:,} | Total: {total:,}")


class ConnectionPool:
    """Simple connection pool for thread-safe database access."""
    
    def __init__(self, conn_str: str, size: int):
        self.conn_str = conn_str
        self.pool: Queue = Queue(maxsize=size)
        for _ in range(size):
            conn = pyodbc.connect(conn_str, autocommit=False)
            self.pool.put(conn)
    
    def get(self) -> pyodbc.Connection:
        return self.pool.get()
    
    def put(self, conn: pyodbc.Connection):
        self.pool.put(conn)
    
    def close_all(self):
        while not self.pool.empty():
            conn = self.pool.get()
            conn.close()


class LoadGenerator:
    """Generates database load while preserving referential integrity."""
    
    def __init__(self, pool: ConnectionPool, insert_pct: int, update_pct: int, 
                 delete_pct: int, stats: Stats):
        self.pool = pool
        self.insert_pct = insert_pct
        self.update_pct = update_pct
        self.delete_pct = delete_pct
        self.stats = stats
        self.running = True
        
        # Cache for foreign key values
        self._cache_lock = threading.Lock()
        self._cache: Dict[str, List] = {}
        self._cache_initialized = False
    
    def _init_cache(self, conn: pyodbc.Connection):
        """Initialize cache with existing foreign key values."""
        with self._cache_lock:
            if self._cache_initialized:
                return
            
            cursor = conn.cursor()
            
            # Cache existing IDs for referential integrity
            cache_queries = {
                'business_entity_ids': "SELECT TOP 1000 BusinessEntityID FROM Person.BusinessEntity ORDER BY NEWID()",
                'person_ids': "SELECT TOP 1000 BusinessEntityID FROM Person.Person ORDER BY NEWID()",
                'address_ids': "SELECT TOP 1000 AddressID FROM Person.Address ORDER BY NEWID()",
                'address_type_ids': "SELECT AddressTypeID FROM Person.AddressType",
                'state_province_ids': "SELECT StateProvinceID FROM Person.StateProvince",
                'product_ids': "SELECT TOP 500 ProductID FROM Production.Product ORDER BY NEWID()",
                'product_category_ids': "SELECT ProductCategoryID FROM Production.ProductCategory",
                'product_subcategory_ids': "SELECT ProductSubcategoryID FROM Production.ProductSubcategory",
                'customer_ids': "SELECT TOP 1000 CustomerID FROM Sales.Customer ORDER BY NEWID()",
                'territory_ids': "SELECT TerritoryID FROM Sales.SalesTerritory",
                'ship_method_ids': "SELECT ShipMethodID FROM Purchasing.ShipMethod",
                'special_offer_ids': "SELECT SpecialOfferID FROM Sales.SpecialOffer",
                'vendor_ids': "SELECT TOP 100 BusinessEntityID FROM Purchasing.Vendor ORDER BY NEWID()",
                'employee_ids': "SELECT BusinessEntityID FROM HumanResources.Employee",
                'department_ids': "SELECT DepartmentID FROM HumanResources.Department",
                'shift_ids': "SELECT ShiftID FROM HumanResources.Shift",
                'location_ids': "SELECT LocationID FROM Production.Location",
                'unit_measure_codes': "SELECT UnitMeasureCode FROM Production.UnitMeasure",
                'currency_codes': "SELECT CurrencyCode FROM Sales.Currency",
                'credit_card_ids': "SELECT TOP 500 CreditCardID FROM Sales.CreditCard ORDER BY NEWID()",
                'sales_order_ids': "SELECT TOP 1000 SalesOrderID FROM Sales.SalesOrderHeader ORDER BY NEWID()",
                'purchase_order_ids': "SELECT TOP 500 PurchaseOrderID FROM Purchasing.PurchaseOrderHeader ORDER BY NEWID()",
                'work_order_ids': "SELECT TOP 500 WorkOrderID FROM Production.WorkOrder ORDER BY NEWID()",
            }
            
            for key, query in cache_queries.items():
                try:
                    cursor.execute(query)
                    self._cache[key] = [row[0] for row in cursor.fetchall()]
                except:
                    self._cache[key] = []
            
            cursor.close()
            self._cache_initialized = True
    
    def _get_cached(self, key: str) -> Optional[any]:
        """Get a random value from cache."""
        with self._cache_lock:
            values = self._cache.get(key, [])
            return random.choice(values) if values else None
    
    def _add_to_cache(self, key: str, value: any):
        """Add a value to cache."""
        with self._cache_lock:
            if key not in self._cache:
                self._cache[key] = []
            self._cache[key].append(value)
            # Keep cache size bounded
            if len(self._cache[key]) > 2000:
                self._cache[key] = self._cache[key][-1000:]
    
    def _remove_from_cache(self, key: str, value: any):
        """Remove a value from cache."""
        with self._cache_lock:
            if key in self._cache and value in self._cache[key]:
                self._cache[key].remove(value)
    
    def _random_string(self, length: int = 10) -> str:
        return ''.join(random.choices(string.ascii_letters, k=length))
    
    def _random_phone(self) -> str:
        return f"{random.randint(100,999)}-{random.randint(100,999)}-{random.randint(1000,9999)}"
    
    def _random_email(self, name: str) -> str:
        domains = ['email.com', 'mail.com', 'test.com', 'example.com']
        return f"{name.lower()}{random.randint(1,9999)}@{random.choice(domains)}"
    
    def _random_date(self, start_year: int = 2020, end_year: int = 2025) -> datetime:
        start = datetime(start_year, 1, 1)
        end = datetime(end_year, 12, 31)
        delta = end - start
        return start + timedelta(days=random.randint(0, delta.days))
    
    # ==================== INSERT OPERATIONS ====================
    
    def insert_address(self, cursor) -> bool:
        """Insert a new address."""
        state_id = self._get_cached('state_province_ids')
        if not state_id:
            return False
        
        cursor.execute("""
            INSERT INTO Person.Address (AddressLine1, City, StateProvinceID, PostalCode, rowguid, ModifiedDate)
            VALUES (?, ?, ?, ?, NEWID(), GETDATE())
        """, (
            f"{random.randint(1, 9999)} {self._random_string(8)} St.",
            self._random_string(10),
            state_id,
            f"{random.randint(10000, 99999)}"
        ))
        
        cursor.execute("SELECT @@IDENTITY")
        new_id = cursor.fetchone()[0]
        if new_id:
            self._add_to_cache('address_ids', int(new_id))
        return True
    
    def insert_person(self, cursor) -> bool:
        """Insert a new person with business entity."""
        # First create business entity
        cursor.execute("""
            INSERT INTO Person.BusinessEntity (rowguid, ModifiedDate)
            VALUES (NEWID(), GETDATE())
        """)
        cursor.execute("SELECT @@IDENTITY")
        be_id = int(cursor.fetchone()[0])
        self._add_to_cache('business_entity_ids', be_id)
        
        # Then create person
        first_name = self._random_string(8)
        last_name = self._random_string(10)
        cursor.execute("""
            INSERT INTO Person.Person (BusinessEntityID, PersonType, NameStyle, FirstName, LastName, 
                                       EmailPromotion, rowguid, ModifiedDate)
            VALUES (?, 'IN', 0, ?, ?, ?, NEWID(), GETDATE())
        """, (be_id, first_name, last_name, random.randint(0, 2)))
        
        self._add_to_cache('person_ids', be_id)
        return True
    
    def insert_email_address(self, cursor) -> bool:
        """Insert a new email address for existing person."""
        person_id = self._get_cached('person_ids')
        if not person_id:
            return False
        
        cursor.execute("""
            INSERT INTO Person.EmailAddress (BusinessEntityID, EmailAddress, rowguid, ModifiedDate)
            VALUES (?, ?, NEWID(), GETDATE())
        """, (person_id, self._random_email(self._random_string(6))))
        return True
    
    def insert_phone(self, cursor) -> bool:
        """Insert a new phone number for existing person."""
        person_id = self._get_cached('person_ids')
        if not person_id:
            return False
        
        phone_types = [1, 2, 3]  # Cell, Home, Work
        cursor.execute("""
            INSERT INTO Person.PersonPhone (BusinessEntityID, PhoneNumber, PhoneNumberTypeID, ModifiedDate)
            VALUES (?, ?, ?, GETDATE())
        """, (person_id, self._random_phone(), random.choice(phone_types)))
        return True
    
    def insert_product_review(self, cursor) -> bool:
        """Insert a new product review."""
        product_id = self._get_cached('product_ids')
        if not product_id:
            return False
        
        cursor.execute("""
            INSERT INTO Production.ProductReview (ProductID, ReviewerName, ReviewDate, EmailAddress, 
                                                   Rating, Comments, ModifiedDate)
            VALUES (?, ?, GETDATE(), ?, ?, ?, GETDATE())
        """, (
            product_id,
            self._random_string(12),
            self._random_email(self._random_string(6)),
            random.randint(1, 5),
            f"Review comment: {self._random_string(50)}"
        ))
        return True
    
    def insert_shopping_cart_item(self, cursor) -> bool:
        """Insert a shopping cart item."""
        product_id = self._get_cached('product_ids')
        if not product_id:
            return False
        
        cursor.execute("""
            INSERT INTO Sales.ShoppingCartItem (ShoppingCartID, Quantity, ProductID, DateCreated, ModifiedDate)
            VALUES (?, ?, ?, GETDATE(), GETDATE())
        """, (
            f"CART-{uuid.uuid4().hex[:8].upper()}",
            random.randint(1, 10),
            product_id
        ))
        return True
    
    def insert_transaction_history(self, cursor) -> bool:
        """Insert a transaction history record."""
        product_id = self._get_cached('product_ids')
        if not product_id:
            return False
        
        trans_types = ['W', 'S', 'P']  # Work Order, Sales Order, Purchase Order
        cursor.execute("""
            INSERT INTO Production.TransactionHistory (ProductID, ReferenceOrderID, ReferenceOrderLineID,
                                                        TransactionDate, TransactionType, Quantity, 
                                                        ActualCost, ModifiedDate)
            VALUES (?, ?, ?, GETDATE(), ?, ?, ?, GETDATE())
        """, (
            product_id,
            random.randint(1, 100000),
            random.randint(0, 10),
            random.choice(trans_types),
            random.randint(1, 100),
            round(random.uniform(10.0, 1000.0), 4)
        ))
        return True
    
    def insert_sales_order(self, cursor) -> bool:
        """Insert a sales order with details (complex referential integrity)."""
        customer_id = self._get_cached('customer_ids')
        address_id = self._get_cached('address_ids')
        
        if not all([customer_id, address_id]):
            return False
        
        # Get optional foreign keys, use NULL or ensure they exist
        territory_id = self._get_cached('territory_ids')  # Can be NULL
        ship_method_id = self._get_cached('ship_method_ids')
        
        # If no ship method exists, create one
        if not ship_method_id:
            cursor.execute("""
                IF NOT EXISTS (SELECT 1 FROM Purchasing.ShipMethod)
                INSERT INTO Purchasing.ShipMethod (Name, ShipBase, ShipRate, rowguid, ModifiedDate)
                VALUES ('Standard Shipping', 3.95, 0.99, NEWID(), GETDATE())
            """)
            cursor.execute("SELECT TOP 1 ShipMethodID FROM Purchasing.ShipMethod")
            row = cursor.fetchone()
            if row:
                ship_method_id = row[0]
                self._add_to_cache('ship_method_ids', ship_method_id)
            else:
                return False
        
        # If no special offer exists, create the default "No Discount" offer
        special_offer_id = self._get_cached('special_offer_ids')
        if not special_offer_id:
            cursor.execute("""
                IF NOT EXISTS (SELECT 1 FROM Sales.SpecialOffer)
                INSERT INTO Sales.SpecialOffer (Description, DiscountPct, Type, Category, 
                                                 StartDate, EndDate, MinQty, rowguid, ModifiedDate)
                VALUES ('No Discount', 0.00, 'No Discount', 'No Discount', 
                        '2011-05-01', '2030-12-31', 0, NEWID(), GETDATE())
            """)
            cursor.execute("SELECT TOP 1 SpecialOfferID FROM Sales.SpecialOffer")
            row = cursor.fetchone()
            if row:
                special_offer_id = row[0]
                self._add_to_cache('special_offer_ids', special_offer_id)
            else:
                return False
        
        order_date = datetime.now()
        due_date = order_date + timedelta(days=random.randint(7, 30))
        ship_date = order_date + timedelta(days=random.randint(1, 5))
        
        subtotal = round(random.uniform(100, 5000), 4)
        tax_amt = round(subtotal * 0.08, 4)  # ~8% tax
        freight = round(random.uniform(5, 100), 4)
        
        cursor.execute("""
            INSERT INTO Sales.SalesOrderHeader (RevisionNumber, OrderDate, DueDate, ShipDate, Status,
                                                 OnlineOrderFlag, CustomerID, TerritoryID, 
                                                 BillToAddressID, ShipToAddressID, ShipMethodID,
                                                 SubTotal, TaxAmt, Freight, rowguid, ModifiedDate)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NEWID(), GETDATE())
        """, (
            0, order_date, due_date, ship_date,
            5, 1, customer_id, territory_id, address_id, address_id, ship_method_id,
            subtotal, tax_amt, freight
        ))
        
        cursor.execute("SELECT @@IDENTITY")
        order_id = int(cursor.fetchone()[0])
        self._add_to_cache('sales_order_ids', order_id)
        
        # Add 1-5 order details
        num_items = random.randint(1, 5)
        product_ids = [self._get_cached('product_ids') for _ in range(num_items)]
        
        for product_id in product_ids:
            if product_id:
                # Ensure SpecialOfferProduct entry exists for this product/offer combination
                cursor.execute("""
                    IF NOT EXISTS (SELECT 1 FROM Sales.SpecialOfferProduct 
                                   WHERE SpecialOfferID = ? AND ProductID = ?)
                    INSERT INTO Sales.SpecialOfferProduct (SpecialOfferID, ProductID, rowguid, ModifiedDate)
                    VALUES (?, ?, NEWID(), GETDATE())
                """, (special_offer_id, product_id, special_offer_id, product_id))
                
                unit_price = round(random.uniform(10, 500), 4)
                qty = random.randint(1, 10)
                discount = round(random.uniform(0, 0.2), 4)
                
                cursor.execute("""
                    INSERT INTO Sales.SalesOrderDetail (SalesOrderID, CarrierTrackingNumber, OrderQty,
                                                        ProductID, SpecialOfferID, UnitPrice, 
                                                        UnitPriceDiscount, rowguid, ModifiedDate)
                    VALUES (?, ?, ?, ?, ?, ?, ?, NEWID(), GETDATE())
                """, (
                    order_id,
                    f"TRACK-{random.randint(100000, 999999)}",
                    qty,
                    product_id,
                    special_offer_id,
                    unit_price,
                    discount
                ))
        
        return True
    
    # ==================== UPDATE OPERATIONS ====================
    
    def update_person(self, cursor) -> bool:
        """Update a person's name."""
        person_id = self._get_cached('person_ids')
        if not person_id:
            return False
        
        cursor.execute("""
            UPDATE Person.Person 
            SET MiddleName = ?, ModifiedDate = GETDATE()
            WHERE BusinessEntityID = ?
        """, (self._random_string(1), person_id))
        return cursor.rowcount > 0
    
    def update_address(self, cursor) -> bool:
        """Update an address."""
        address_id = self._get_cached('address_ids')
        if not address_id:
            return False
        
        cursor.execute("""
            UPDATE Person.Address 
            SET AddressLine2 = ?, ModifiedDate = GETDATE()
            WHERE AddressID = ?
        """, (f"Suite {random.randint(100, 999)}", address_id))
        return cursor.rowcount > 0
    
    def update_product_inventory(self, cursor) -> bool:
        """Update product inventory quantity."""
        product_id = self._get_cached('product_ids')
        location_id = self._get_cached('location_ids')
        if not product_id or not location_id:
            return False
        
        cursor.execute("""
            UPDATE Production.ProductInventory 
            SET Quantity = Quantity + ?, ModifiedDate = GETDATE()
            WHERE ProductID = ? AND LocationID = ?
        """, (random.randint(-5, 20), product_id, location_id))
        return cursor.rowcount > 0
    
    def update_product_list_price(self, cursor) -> bool:
        """Update product list price history."""
        product_id = self._get_cached('product_ids')
        if not product_id:
            return False
        
        # End current price and insert new one
        cursor.execute("""
            UPDATE Production.ProductListPriceHistory 
            SET EndDate = GETDATE(), ModifiedDate = GETDATE()
            WHERE ProductID = ? AND EndDate IS NULL
        """, (product_id,))
        
        cursor.execute("""
            INSERT INTO Production.ProductListPriceHistory (ProductID, StartDate, ListPrice, ModifiedDate)
            VALUES (?, GETDATE(), ?, GETDATE())
        """, (product_id, round(random.uniform(50, 2000), 4)))
        return True
    
    def update_sales_order_status(self, cursor) -> bool:
        """Update sales order status."""
        order_id = self._get_cached('sales_order_ids')
        if not order_id:
            return False
        
        cursor.execute("""
            UPDATE Sales.SalesOrderHeader 
            SET Status = ?, RevisionNumber = RevisionNumber + 1, ModifiedDate = GETDATE()
            WHERE SalesOrderID = ?
        """, (random.randint(1, 6), order_id))
        return cursor.rowcount > 0
    
    def update_employee_vacation_hours(self, cursor) -> bool:
        """Update employee vacation hours."""
        employee_id = self._get_cached('employee_ids')
        if not employee_id:
            return False
        
        cursor.execute("""
            UPDATE HumanResources.Employee 
            SET VacationHours = VacationHours + ?, ModifiedDate = GETDATE()
            WHERE BusinessEntityID = ? AND VacationHours < 200
        """, (random.randint(-8, 8), employee_id))
        return cursor.rowcount > 0
    
    def update_currency_rate(self, cursor) -> bool:
        """Insert/update currency rate."""
        from_currency = self._get_cached('currency_codes')
        to_currency = self._get_cached('currency_codes')
        if not from_currency or not to_currency or from_currency == to_currency:
            return False
        
        cursor.execute("""
            INSERT INTO Sales.CurrencyRate (CurrencyRateDate, FromCurrencyCode, ToCurrencyCode, 
                                            AverageRate, EndOfDayRate, ModifiedDate)
            VALUES (GETDATE(), ?, ?, ?, ?, GETDATE())
        """, (
            from_currency, to_currency,
            round(random.uniform(0.5, 2.0), 4),
            round(random.uniform(0.5, 2.0), 4)
        ))
        return True
    
    # ==================== DELETE OPERATIONS ====================
    
    def delete_shopping_cart_item(self, cursor) -> bool:
        """Delete old shopping cart items (safe delete)."""
        cursor.execute("""
            DELETE TOP (1) FROM Sales.ShoppingCartItem 
            WHERE DateCreated < DATEADD(hour, -1, GETDATE())
        """)
        return cursor.rowcount > 0
    
    def delete_email_address(self, cursor) -> bool:
        """Delete an email address (preserves person)."""
        person_id = self._get_cached('person_ids')
        if not person_id:
            return False
        
        # Only delete if person has multiple emails
        cursor.execute("""
            DELETE FROM Person.EmailAddress 
            WHERE BusinessEntityID = ? 
            AND EmailAddressID = (
                SELECT MIN(EmailAddressID) FROM Person.EmailAddress 
                WHERE BusinessEntityID = ?
                GROUP BY BusinessEntityID HAVING COUNT(*) > 1
            )
        """, (person_id, person_id))
        return cursor.rowcount > 0
    
    def delete_phone(self, cursor) -> bool:
        """Delete a phone number (preserves person)."""
        person_id = self._get_cached('person_ids')
        if not person_id:
            return False
        
        # Only delete if person has multiple phones
        cursor.execute("""
            DELETE TOP (1) FROM Person.PersonPhone 
            WHERE BusinessEntityID = ?
            AND (SELECT COUNT(*) FROM Person.PersonPhone WHERE BusinessEntityID = ?) > 1
        """, (person_id, person_id))
        return cursor.rowcount > 0
    
    def delete_product_review(self, cursor) -> bool:
        """Delete a product review (no dependencies)."""
        product_id = self._get_cached('product_ids')
        if not product_id:
            return False
        
        cursor.execute("""
            DELETE TOP (1) FROM Production.ProductReview 
            WHERE ProductID = ?
        """, (product_id,))
        return cursor.rowcount > 0
    
    def delete_transaction_history(self, cursor) -> bool:
        """Delete old transaction history (safe delete)."""
        cursor.execute("""
            DELETE TOP (1) FROM Production.TransactionHistory 
            WHERE TransactionDate < DATEADD(year, -2, GETDATE())
        """)
        return cursor.rowcount > 0
    
    def delete_currency_rate(self, cursor) -> bool:
        """Delete old currency rate."""
        cursor.execute("""
            DELETE TOP (1) FROM Sales.CurrencyRate 
            WHERE CurrencyRateDate < DATEADD(month, -6, GETDATE())
        """)
        return cursor.rowcount > 0
    
    # ==================== OPERATION DISPATCH ====================
    
    def _pick_operation(self) -> str:
        """Pick an operation type based on configured ratios."""
        r = random.randint(1, 100)
        if r <= self.insert_pct:
            return 'insert'
        elif r <= self.insert_pct + self.update_pct:
            return 'update'
        else:
            return 'delete'
    
    def _execute_insert(self, cursor) -> bool:
        """Execute a random insert operation."""
        operations = [
            self.insert_address,
            self.insert_person,
            self.insert_email_address,
            self.insert_phone,
            self.insert_product_review,
            self.insert_shopping_cart_item,
            self.insert_transaction_history,
            self.insert_sales_order,
        ]
        return random.choice(operations)(cursor)
    
    def _execute_update(self, cursor) -> bool:
        """Execute a random update operation."""
        operations = [
            self.update_person,
            self.update_address,
            self.update_product_inventory,
            self.update_product_list_price,
            self.update_sales_order_status,
            self.update_employee_vacation_hours,
            self.update_currency_rate,
        ]
        return random.choice(operations)(cursor)
    
    def _execute_delete(self, cursor) -> bool:
        """Execute a random delete operation."""
        operations = [
            self.delete_shopping_cart_item,
            self.delete_email_address,
            self.delete_phone,
            self.delete_product_review,
            self.delete_transaction_history,
            self.delete_currency_rate,
        ]
        return random.choice(operations)(cursor)
    
    def run_workload(self, thread_id: int):
        """Run workload for a single thread."""
        conn = self.pool.get()
        cursor = conn.cursor()
        
        try:
            # Initialize cache on first thread
            self._init_cache(conn)
            
            while self.running:
                op_type = self._pick_operation()
                
                try:
                    if op_type == 'insert':
                        if self._execute_insert(cursor):
                            self.stats.record_insert()
                    elif op_type == 'update':
                        if self._execute_update(cursor):
                            self.stats.record_update()
                    else:
                        if self._execute_delete(cursor):
                            self.stats.record_delete()
                    
                    conn.commit()
                    
                except pyodbc.Error as e:
                    self.stats.record_error()
                    conn.rollback()
                
                # Small delay to prevent CPU spinning
                time.sleep(random.uniform(0.001, 0.01))
                
        finally:
            cursor.close()
            self.pool.put(conn)
    
    def stop(self):
        """Signal all threads to stop."""
        self.running = False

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


def print_progress(stats: Stats, start_time: float, duration: int):
    """Print progress statistics."""
    elapsed = time.time() - start_time
    remaining = max(0, duration - elapsed)
    ops_per_sec = stats.total() / elapsed if elapsed > 0 else 0
    
    print(f"\r[{elapsed:6.1f}s / {duration}s] {stats} | {ops_per_sec:.1f} ops/sec", end='', flush=True)


def main():
    parser = argparse.ArgumentParser(
        description='Generate database load for AdventureWorks with configurable operation ratios'
    )
    parser.add_argument('--server', required=True, help='SQL Server hostname or IP')
    parser.add_argument('--database', default='AdventureWorks', help='Database name')
    parser.add_argument('--user', help='SQL Server username (omit for Windows Auth)')
    parser.add_argument('--password', help='SQL Server password')
    parser.add_argument('--threads', type=int, default=4, help='Number of worker threads (default: 4)')
    parser.add_argument('--insert', type=int, default=40, help='Insert percentage (default: 40)')
    parser.add_argument('--update', type=int, default=50, help='Update percentage (default: 50)')
    parser.add_argument('--delete', type=int, default=10, help='Delete percentage (default: 10)')
    parser.add_argument('--duration', type=int, default=60, help='Duration in seconds (default: 60)')
    
    args = parser.parse_args()
    
    # Validate ratios
    total_pct = args.insert + args.update + args.delete
    if total_pct != 100:
        print(f"Error: Insert + Update + Delete must equal 100 (got {total_pct})")
        sys.exit(1)
    
    conn_str = get_connection_string(args.server, args.database, args.user, args.password)
    
    print("=" * 70)
    print("AdventureWorks Load Generator")
    print("=" * 70)
    print(f"Server: {args.server}")
    print(f"Database: {args.database}")
    print(f"Threads: {args.threads}")
    print(f"Ratios: INSERT={args.insert}% UPDATE={args.update}% DELETE={args.delete}%")
    print(f"Duration: {args.duration} seconds")
    print("=" * 70)
    print("\nInitializing connection pool...")
    
    try:
        # Create connection pool
        pool = ConnectionPool(conn_str, args.threads + 1)
        stats = Stats()
        
        # Create load generator
        generator = LoadGenerator(pool, args.insert, args.update, args.delete, stats)
        
        print(f"Starting {args.threads} worker threads...\n")
        start_time = time.time()
        
        # Start worker threads
        with ThreadPoolExecutor(max_workers=args.threads) as executor:
            futures = [
                executor.submit(generator.run_workload, i) 
                for i in range(args.threads)
            ]
            
            # Print progress while running
            try:
                while time.time() - start_time < args.duration:
                    print_progress(stats, start_time, args.duration)
                    time.sleep(0.5)
            except KeyboardInterrupt:
                print("\n\nInterrupted by user...")
            
            # Signal threads to stop
            generator.stop()
            
            # Wait for threads to complete
            for future in futures:
                future.result()
        
        # Final statistics
        elapsed = time.time() - start_time
        print(f"\n\n{'=' * 70}")
        print("Final Statistics")
        print("=" * 70)
        print(f"Duration: {elapsed:.2f} seconds")
        print(f"Total operations: {stats.total():,}")
        print(f"  Inserts: {stats.inserts:,} ({100*stats.inserts/max(1,stats.total()):.1f}%)")
        print(f"  Updates: {stats.updates:,} ({100*stats.updates/max(1,stats.total()):.1f}%)")
        print(f"  Deletes: {stats.deletes:,} ({100*stats.deletes/max(1,stats.total()):.1f}%)")
        print(f"  Errors:  {stats.errors:,}")
        print(f"Throughput: {stats.total()/elapsed:.2f} ops/sec")
        print("=" * 70)
        
        pool.close_all()
        
    except pyodbc.Error as e:
        print(f"\nDatabase error: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"\nError: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
